import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { Preferences } from "@ui-sdk/react/preferences";
import { LucideProvider } from "lucide-react";

import { colorScheme } from "@/lib/color-scheme";
import { queryClient } from "@/lib/query-client";
import { router } from "@/router";
import "./styles/global.css";
import "./styles/highlighting.css";

const root = document.getElementById("root");
if (!root) throw new Error("index.html has no #root element");

createRoot(root).render(
  <StrictMode>
    <Preferences preferences={[colorScheme]}>
      <QueryClientProvider client={queryClient}>
        {/* Icons render from 12px to 16px, and a stroke that scales with them looks faint at 12px. */}
        <LucideProvider strokeWidth={1.25} nonScalingStroke>
          <RouterProvider router={router} />
        </LucideProvider>
      </QueryClientProvider>
    </Preferences>
  </StrictMode>,
);
