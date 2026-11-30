use std::sync::Arc;

use bytes::Bytes;
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use futures::StreamExt;
use schemreg::error::error_code;
use schemreg::{
    CachedSchemaRegistry, CompatibilityLevel, ConfluentSchemaRegistry, RetryPolicy, Schema,
    SchemaId, SchemaRegError, SchemaRegistryClient as _, SchemaVersion,
};
use secrecy::ExposeSecret;
use tokio::sync::OnceCell;

use crate::config::{SchemaRegistry, SchemaRegistryTuning};
use crate::kafka::error::KafkaError;
use crate::kafka::model::{
    KnownSchemas, LatestSchema, NewSchema, RegisteredSchema, RegisteredVersion,
    SchemaCompatibility, SchemaDeletion, SchemaReference, SchemaSubject, SchemaType,
};

const MAX_CACHED_SCHEMAS: usize = 10_000;

pub(crate) type Registry = CachedSchemaRegistry<ConfluentSchemaRegistry>;

#[derive(Clone)]
pub struct SchemaRegistryClient {
    cluster: String,
    registry: Arc<Registry>,
    fetch_concurrency: usize,
}

impl SchemaRegistryClient {
    pub fn new(
        cluster: impl Into<String>,
        config: &SchemaRegistry,
        tuning: &SchemaRegistryTuning,
    ) -> Result<Self, KafkaError> {
        let cluster = cluster.into();

        let mut builder = ConfluentSchemaRegistry::builder()
            .url(config.url.as_str())
            .request_timeout(tuning.timeout)
            .retry_policy(RetryPolicy::none());

        if let Some(auth) = &config.auth {
            builder = builder.basic_auth(&auth.username, auth.password.expose_secret());
        }

        let inner = builder
            .build()
            .map_err(|error| KafkaError::SchemaRegistry {
                cluster: cluster.clone(),
                message: error.to_string(),
            })?;

        Ok(Self {
            cluster,
            registry: Arc::new(CachedSchemaRegistry::with_max_entries(
                inner,
                MAX_CACHED_SCHEMAS,
            )),
            fetch_concurrency: tuning.subject_fetch_concurrency.get(),
        })
    }

    pub(crate) fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    pub(crate) fn fail(&self, message: impl Into<String>) -> KafkaError {
        KafkaError::SchemaRegistry {
            cluster: self.cluster.clone(),
            message: message.into(),
        }
    }

    pub async fn subjects(
        &self,
        known: &dyn KnownSchemas,
    ) -> Result<Vec<SchemaSubject>, KafkaError> {
        let names = self
            .registry
            .get_subjects()
            .await
            .map_err(|error| self.fail(error.to_string()))?;

        let global = OnceCell::new();

        let mut subjects: Vec<SchemaSubject> = futures::stream::iter(names)
            .map(|name| {
                let global = &global;
                async move {
                    let loaded = self.load_subject(&name, known.latest(&name), global).await;
                    if let Err(error) = &loaded {
                        tracing::warn!(
                            subject = name.as_str(),
                            error = error.to_string().as_str(),
                            "skipping subject"
                        );
                    }
                    loaded.ok()
                }
            })
            .buffer_unordered(self.fetch_concurrency)
            .filter_map(std::future::ready)
            .collect()
            .await;

        subjects.sort_by(|left, right| left.subject.cmp(&right.subject));
        Ok(subjects)
    }

    pub async fn schema_by_subject_version(
        &self,
        subject: &str,
        version: i32,
    ) -> Result<RegisteredSchema, KafkaError> {
        let latest = self
            .registry
            .get_schema_by_version(subject, SchemaVersion::new(version))
            .await
            .map_err(|error| {
                if error.is_not_found() {
                    KafkaError::UnknownSubject {
                        cluster: self.cluster.clone(),
                        subject: subject.to_owned(),
                        version,
                    }
                } else {
                    self.fail(error.to_string())
                }
            })?;
        self.registered(&latest)
    }

    pub async fn version_ids(
        &self,
        versions: &[(Arc<str>, i32)],
    ) -> Vec<(Arc<str>, RegisteredVersion)> {
        futures::stream::iter(versions.iter().cloned())
            .map(|(subject, version)| async move {
                let read = self
                    .registry
                    .inner()
                    .get_schema_by_version(&subject, SchemaVersion::new(version))
                    .await;
                match read {
                    Ok(schema) => {
                        schema_id(&schema).map(|id| (subject, RegisteredVersion { id, version }))
                    }
                    Err(error) => {
                        tracing::debug!(
                            subject = subject.as_ref(),
                            version,
                            error = error.to_string().as_str(),
                            "no schema id for version"
                        );
                        None
                    }
                }
            })
            .buffer_unordered(self.fetch_concurrency)
            .filter_map(std::future::ready)
            .collect()
            .await
    }

    pub async fn encode(&self, id: i32, json: &str) -> Result<Bytes, KafkaError> {
        let schema = self
            .registry
            .get_schema_by_id(SchemaId::new(id.cast_unsigned()))
            .await
            .map_err(|error| {
                if error.is_not_found() {
                    KafkaError::UnknownSchema {
                        cluster: self.cluster.clone(),
                        id,
                    }
                } else {
                    self.fail(error.to_string())
                }
            })?;
        let dependencies = self
            .dependencies(&schema.references)
            .await
            .map_err(|error| self.fail(error.to_string()))?;
        let registered = RegisteredSchema {
            id,
            schema_type: self.schema_type(&schema)?,
            schema: schema.schema.to_string(),
            references: references(&schema.references),
        };
        let json = json.to_owned();
        tokio::task::spawn_blocking(move || registered.encode(&dependencies, &json))
            .await
            .map_err(|error| self.fail(error.to_string()))?
    }

    pub(crate) async fn dependencies(
        &self,
        references: &[schemreg::SchemaReference],
    ) -> Result<Vec<(String, String)>, SchemaRegError> {
        let roots = self::references(references);
        let mut fetched = HashMap::new();
        let mut pending = roots.clone();
        let mut seen = HashSet::new();

        loop {
            let wave: Vec<SchemaReference> = pending
                .drain(..)
                .filter(|reference| seen.insert((reference.subject.clone(), reference.version)))
                .collect();
            if wave.is_empty() {
                break;
            }

            let mut fetches = futures::stream::iter(wave.into_iter().map(|reference| async move {
                let schema = self
                    .registry
                    .get_schema_by_version(
                        &reference.subject,
                        SchemaVersion::new(reference.version),
                    )
                    .await?;
                Ok::<_, SchemaRegError>((reference, schema))
            }))
            .buffer_unordered(self.fetch_concurrency);

            while let Some(result) = fetches.next().await {
                let (reference, schema) = result?;
                pending.extend(self::references(&schema.references));
                fetched.insert((reference.subject, reference.version), schema);
            }
        }

        Ok(in_dependency_order(roots, &fetched))
    }

    pub async fn register(&self, schema: &NewSchema) -> Result<RegisteredVersion, KafkaError> {
        let schema_type = schema.schema_type.into();
        let references: Vec<schemreg::SchemaReference> = schema
            .references
            .iter()
            .map(|reference| {
                schemreg::SchemaReference::new(
                    &reference.name,
                    &reference.subject,
                    SchemaVersion::new(reference.version),
                )
            })
            .collect();
        self.registry
            .register_schema(&schema.subject, &schema.schema, schema_type, &references)
            .await
            .map_err(|error| self.refusal(error))?;
        let registered = self
            .registry
            .lookup_schema(&schema.subject, &schema.schema, schema_type, &references)
            .await
            .map_err(|error| self.fail(error.to_string()))?
            .ok_or_else(|| self.fail("the registry does not hold the schema it registered"))?;
        Ok(RegisteredVersion {
            id: schema_id(&registered).ok_or_else(|| self.fail("schema is missing id"))?,
            version: registered
                .version
                .map(SchemaVersion::as_i32)
                .ok_or_else(|| self.fail("schema is missing version"))?,
        })
    }

    pub async fn delete(&self, deletion: &SchemaDeletion) -> Result<(), KafkaError> {
        match self.delete_once(deletion, false).await {
            Err(error) if deletion.permanent && is_soft_deleted(&error) => {}
            soft => soft.map_err(|error| self.deletion_error(deletion, error))?,
        }
        if deletion.permanent {
            self.delete_once(deletion, true)
                .await
                .map_err(|error| self.deletion_error(deletion, error))?;
        }
        Ok(())
    }

    async fn delete_once(
        &self,
        deletion: &SchemaDeletion,
        permanent: bool,
    ) -> Result<(), SchemaRegError> {
        match deletion.version {
            None => self
                .registry
                .delete_subject(&deletion.subject, permanent)
                .await
                .map(drop),
            Some(version) => self
                .registry
                .delete_version(&deletion.subject, SchemaVersion::new(version), permanent)
                .await
                .map(drop),
        }
    }

    fn deletion_error(&self, deletion: &SchemaDeletion, error: SchemaRegError) -> KafkaError {
        if error.is_not_found() {
            KafkaError::UnknownSubject {
                cluster: self.cluster.clone(),
                subject: deletion.subject.clone(),
                version: deletion.version.unwrap_or(0),
            }
        } else {
            self.refusal(error)
        }
    }

    pub async fn set_compatibility(
        &self,
        subject: &str,
        level: SchemaCompatibility,
    ) -> Result<(), KafkaError> {
        self.registry
            .set_compatibility(subject, level.into())
            .await
            .map_err(|error| self.refusal(error))
    }

    /// A registry answers a write it will not take with a 4xx code and a
    /// message meant for the user. Confluent sends an incompatible schema as
    /// a bare 409 and an invalid one as 42201.
    fn refusal(&self, error: SchemaRegError) -> KafkaError {
        match error {
            SchemaRegError::Api {
                error_code: 400..500 | 40000..50000,
                message,
            } => KafkaError::RegistryRefused(message),
            error => self.fail(error.to_string()),
        }
    }

    async fn load_subject(
        &self,
        name: &str,
        known: Option<LatestSchema>,
        global: &OnceCell<SchemaCompatibility>,
    ) -> Result<SchemaSubject, KafkaError> {
        let (versions, compatibility) =
            tokio::join!(self.versions(name), self.compatibility(name, global));
        let versions = versions?;

        let latest_version = versions
            .iter()
            .copied()
            .max()
            .ok_or_else(|| self.fail("subject has no versions"))?;
        let latest = match known.filter(|known| known.version == latest_version) {
            Some(known) => known,
            None => self.latest_schema(name, latest_version).await?,
        };

        Ok(SchemaSubject {
            subject: name.to_owned(),
            id: latest.id,
            schema_type: latest.schema_type,
            latest_version,
            versions,
            compatibility,
        })
    }

    async fn versions(&self, name: &str) -> Result<Vec<i32>, KafkaError> {
        let versions = self
            .registry
            .get_versions(name)
            .await
            .map_err(|error| self.fail(error.to_string()))?;
        Ok(versions.into_iter().map(SchemaVersion::as_i32).collect())
    }

    async fn latest_schema(&self, name: &str, version: i32) -> Result<LatestSchema, KafkaError> {
        let schema = self
            .registry
            .get_schema_by_version(name, SchemaVersion::new(version))
            .await
            .map_err(|error| self.fail(error.to_string()))?;
        Ok(LatestSchema {
            version,
            id: schema_id(&schema).ok_or_else(|| self.fail("schema is missing id"))?,
            schema_type: self.schema_type(&schema)?,
        })
    }

    async fn compatibility(
        &self,
        name: &str,
        global: &OnceCell<SchemaCompatibility>,
    ) -> SchemaCompatibility {
        let level = match self.registry.get_compatibility(name).await {
            Err(error) if is_unconfigured(&error) => {
                return *global.get_or_init(|| self.global_compatibility()).await;
            }
            level => readable(level),
        };

        level.unwrap_or_else(|error| {
            tracing::warn!(
                subject = name,
                error = error.as_str(),
                "falling back to NONE compatibility"
            );
            SchemaCompatibility::None
        })
    }

    async fn global_compatibility(&self) -> SchemaCompatibility {
        let level = match self.registry.get_compatibility("").await {
            Err(error) if is_unconfigured(&error) => return SchemaCompatibility::None,
            level => readable(level),
        };

        level.unwrap_or_else(|error| {
            tracing::warn!(error = error.as_str(), "falling back to NONE compatibility");
            SchemaCompatibility::None
        })
    }

    fn schema_type(&self, schema: &Schema) -> Result<SchemaType, KafkaError> {
        SchemaType::try_from(schema.schema_type).map_err(|unknown| self.fail(unknown.to_string()))
    }

    fn registered(&self, schema: &Schema) -> Result<RegisteredSchema, KafkaError> {
        Ok(RegisteredSchema {
            id: schema_id(schema).ok_or_else(|| self.fail("schema is missing id"))?,
            schema_type: self.schema_type(schema)?,
            schema: schema.schema.to_string(),
            references: references(&schema.references),
        })
    }
}

enum Visit {
    Enter(SchemaReference),
    Leave(String, Arc<Schema>),
}

fn in_dependency_order(
    roots: Vec<SchemaReference>,
    fetched: &HashMap<(String, i32), Arc<Schema>>,
) -> Vec<(String, String)> {
    let mut ordered = Vec::with_capacity(fetched.len());
    let mut entered = HashSet::with_capacity(fetched.len());
    let mut visits: Vec<Visit> = roots.into_iter().map(Visit::Enter).collect();

    while let Some(visit) = visits.pop() {
        match visit {
            Visit::Enter(reference) => {
                let key = (reference.subject, reference.version);
                if let Some(schema) = fetched.get(&key)
                    && entered.insert(key)
                {
                    visits.push(Visit::Leave(reference.name, Arc::clone(schema)));
                    visits.extend(references(&schema.references).into_iter().map(Visit::Enter));
                }
            }
            Visit::Leave(name, schema) => ordered.push((name, schema.schema.to_string())),
        }
    }

    ordered
}

fn readable(
    level: Result<CompatibilityLevel, SchemaRegError>,
) -> Result<SchemaCompatibility, String> {
    let level = level.map_err(|error| error.to_string())?;
    SchemaCompatibility::try_from(level).map_err(|unknown| unknown.to_string())
}

fn is_soft_deleted(error: &SchemaRegError) -> bool {
    matches!(
        error.error_code(),
        Some(error_code::SUBJECT_SOFT_DELETED | error_code::VERSION_SOFT_DELETED)
    )
}

/// Confluent reports a subject with no compatibility override as `40408`, which
/// is a 404 the crate does not classify as not-found because it is not about a
/// missing subject. Registries that do not implement the code answer a bare
/// 404 instead.
fn is_unconfigured(error: &SchemaRegError) -> bool {
    error.is_not_found()
        || error.error_code() == Some(error_code::SUBJECT_COMPATIBILITY_NOT_CONFIGURED)
}

pub(crate) fn schema_id(schema: &Schema) -> Option<i32> {
    i32::try_from(SchemaId::as_u32(schema.id?)).ok()
}

pub(crate) fn references(references: &[schemreg::SchemaReference]) -> Vec<SchemaReference> {
    references
        .iter()
        .map(|reference| SchemaReference {
            name: reference.name.clone(),
            subject: reference.subject.clone(),
            version: reference.version.as_i32(),
        })
        .collect()
}

#[cfg(test)]
mod tests;
