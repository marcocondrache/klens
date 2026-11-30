import { useState } from "react";
import { TriangleAlertIcon } from "lucide-react";
import { Navigate, Outlet, createFileRoute, useMatch } from "@tanstack/react-router";
import { useShortcut } from "@ui-sdk/react/shortcuts";

import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { SidebarInset, SidebarProvider } from "@/components/ui/sidebar";
import { AppHeader } from "@/components/app-header";
import { AppSidebar } from "@/components/app-sidebar";
import { CommandPalette } from "@/components/command-palette";
import { CatalogLoading, ClustersLoading } from "@/components/page-loading";
import { usePageTitle } from "@/hooks/use-page-title";
import { useClusterHealth, useClusterNames } from "@/lib/api/catalog";
import { useUpdates, type Scope } from "@/lib/api/updates";
import { isFirstCatalogPending, useClusterName } from "@/lib/clusters";
import { findSearchHotkeyTarget } from "@/lib/keyboard";
import { NotFoundPage } from "@/routes/-not-found";

export const Route = createFileRoute("/cluster/$cluster")({
  component: AppLayout,
  notFoundComponent: NotFoundPage,
});

function AppLayout() {
  const cluster = useClusterName();
  const { data: clusters, isPending } = useClusterNames();
  const { data: health } = useClusterHealth(cluster);
  const scope = useRouteScope();
  useUpdates(cluster, scope);
  usePageTitle();
  const [paletteOpen, setPaletteOpen] = useState(false);
  const known = clusters?.includes(cluster);

  function focusSearch() {
    const search = findSearchHotkeyTarget();
    if (search) {
      search.focus();
    } else {
      setPaletteOpen(true);
    }
  }

  useShortcut("mod+k", () => setPaletteOpen(true), { description: "Search" });
  useShortcut("/", focusSearch, { description: "Search this page" });

  if (!isPending && clusters && clusters.length > 0 && !known) {
    return <Navigate to="/cluster/$cluster" params={{ cluster: clusters[0] }} replace />;
  }

  if (isPending) {
    return <ClustersLoading />;
  }

  if (isFirstCatalogPending(health)) {
    return <CatalogLoading />;
  }

  const topology = health?.topology;

  return (
    <SidebarProvider defaultOpen={sidebarDefaultOpen()} className="h-svh">
      <AppSidebar variant="inset" />
      <SidebarInset className="min-h-0 min-w-0 overflow-hidden md:peer-data-[variant=inset]:rounded-lg md:peer-data-[variant=inset]:border md:peer-data-[variant=inset]:shadow-xs">
        <AppHeader onSearch={() => setPaletteOpen(true)} />
        <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-4 py-4 md:px-6 md:py-5">
          {topology?.lastError ? (
            <Alert variant="destructive">
              <TriangleAlertIcon />
              <AlertTitle>
                {topology.updatedAt == null ? "Cluster unreachable" : "Topology lane failing"}
              </AlertTitle>
              <AlertDescription>{topology.lastError}</AlertDescription>
            </Alert>
          ) : null}
          <Outlet />
        </div>
      </SidebarInset>
      <CommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} />
    </SidebarProvider>
  );
}

/** Restores the state `SidebarProvider` persists in the `sidebar_state` cookie. */
function sidebarDefaultOpen(): boolean {
  return !document.cookie.split("; ").includes("sidebar_state=false");
}

function useRouteScope(): Scope {
  const topic = useMatch({
    from: "/cluster/$cluster/topics_/$topic",
    shouldThrow: false,
    select: (match) => match.params.topic,
  });
  const group = useMatch({
    from: "/cluster/$cluster/groups_/$group",
    shouldThrow: false,
    select: (match) => match.params.group,
  });

  return { topic, group };
}
