import { createColorScheme, createLocalStorage } from "@ui-sdk/core";

// next-themes kept the choice under "theme", so saved choices carry over.
export const colorScheme = createColorScheme({
  defaultValue: "dark",
  storage: createLocalStorage("theme"),
  global: true,
});
