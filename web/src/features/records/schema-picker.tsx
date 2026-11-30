import { useMemo } from "react";
import { SelectTrigger as SelectTriggerPrimitive } from "@ui-sdk/react/select";
import { ChevronsUpDownIcon, SearchIcon } from "lucide-react";

import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectEmpty,
  SelectGroup,
  SelectGroupLabel,
  SelectInput,
  SelectItem,
  SelectList,
} from "@/components/ui/select";
import { useSubjectRows } from "@/lib/api/catalog";
import type { SubjectRow } from "@/lib/api/types";
import { cn } from "@/lib/utils";

type SchemaOption = { id: number | null; label: string; detail: string | null };

type SchemaGroup = { value: string; label: string | null; items: SchemaOption[] };

const RAW: SchemaOption = { id: null, label: "Raw", detail: null };

function optionValue(option: SchemaOption): string {
  return option.id == null ? "raw" : String(option.id);
}

function subjectOption(row: SubjectRow): SchemaOption {
  return { id: row.id, label: row.subject, detail: `${row.type} · v${row.latestVersion}` };
}

export function SchemaPicker({
  cluster,
  preferred,
  value,
  onChange,
  label,
  placeholder,
  raw = false,
}: {
  cluster: string;
  preferred: string;
  value: number | null;
  onChange: (id: number | null) => void;
  label: string;
  placeholder: string;
  raw?: boolean;
}) {
  const { data: subjects } = useSubjectRows(cluster);
  const options = useMemo(() => {
    const rows = subjects?.rows ?? [];
    return {
      pinned: rows.filter((subject) => subject.subject === preferred).map(subjectOption),
      rest: rows.filter((subject) => subject.subject !== preferred).map(subjectOption),
    };
  }, [preferred, subjects]);
  const all = [...options.pinned, ...options.rest];
  const selected = all.find((option) => option.id === value) ?? null;

  if (all.length === 0) {
    return null;
  }

  const groups: SchemaGroup[] = raw ? [{ value: "raw", label: null, items: [RAW] }] : [];
  if (options.pinned.length > 0) {
    groups.push({ value: "suggested", label: "Suggested", items: options.pinned });
  }
  if (options.rest.length > 0) {
    groups.push({
      value: "all",
      label: options.pinned.length > 0 ? "All" : null,
      items: options.rest,
    });
  }

  const selectedValue = selected ? optionValue(selected) : raw ? optionValue(RAW) : null;

  return (
    <Select
      value={selectedValue}
      onValueChange={(next) => {
        const option = [RAW, ...all].find((candidate) => optionValue(candidate) === next);
        if (option) onChange(option.id);
      }}
    >
      <SelectTriggerPrimitive
        render={
          <Button
            variant="outline"
            className="max-w-64 min-w-0 gap-1 font-normal"
            aria-label={label}
          />
        }
      >
        <span className={cn("min-w-0 truncate", selected ? "font-mono" : "text-muted-foreground")}>
          {selected ? selected.label : placeholder}
        </span>
        {selected ? (
          <span className="shrink-0 text-muted-foreground">{selected.detail}</span>
        ) : null}
        <ChevronsUpDownIcon className="shrink-0 text-muted-foreground" />
      </SelectTriggerPrimitive>
      <SelectContent
        alignItemWithTrigger={false}
        align="start"
        className="flex w-80 flex-col overflow-hidden"
      >
        <div className="relative p-1 pb-0">
          <SelectInput
            aria-label="Search subjects"
            placeholder="Search subjects…"
            className="pr-8"
          />
          <SearchIcon className="pointer-events-none absolute top-1/2 right-3 size-4 -translate-y-1/2 opacity-50" />
        </div>
        <SelectEmpty>No matching subjects.</SelectEmpty>
        <SelectList>
          {groups.map((group) => (
            <SelectGroup key={group.value} className="p-1">
              {group.label ? (
                <SelectGroupLabel className="font-medium">{group.label}</SelectGroupLabel>
              ) : null}
              {group.items.map((option) => (
                <SelectItem
                  key={optionValue(option)}
                  value={optionValue(option)}
                  label={option.label}
                  className="min-w-0 rounded-sm px-2 py-1.5 pr-8"
                >
                  <span
                    className={cn("min-w-0 flex-1 truncate", option.id != null && "font-mono")}
                    title={option.id != null ? option.label : undefined}
                  >
                    {option.label}
                  </span>
                  {option.detail ? (
                    <span className="shrink-0 text-xs text-muted-foreground">{option.detail}</span>
                  ) : null}
                </SelectItem>
              ))}
            </SelectGroup>
          ))}
        </SelectList>
      </SelectContent>
    </Select>
  );
}
