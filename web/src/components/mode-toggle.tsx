import { MoonIcon, SunIcon } from "lucide-react";
import { usePreference } from "@ui-sdk/react/preferences";

import { IconButton } from "@/components/icon-button";
import { colorScheme } from "@/lib/color-scheme";

export function ModeToggle() {
  const { resolved } = usePreference(colorScheme);
  const dark = resolved !== "light";

  return (
    <IconButton
      label="Toggle theme"
      tooltip={dark ? "Light mode" : "Dark mode"}
      size="icon-sm"
      onClick={() => colorScheme.set(dark ? "light" : "dark")}
    >
      {dark ? <MoonIcon /> : <SunIcon />}
    </IconButton>
  );
}
