import * as React from "react";
import { DateInput as DateInputPrimitive, DateInputSegment } from "@ui-sdk/react/date-input";
import { cn } from "cn";

const EDITABLE_SEGMENT =
  "h-5.5 w-[calc(2ch+4px)] rounded-sm bg-transparent px-0.5 text-center caret-transparent outline-none selection:bg-transparent placeholder:text-muted-foreground focus:bg-primary focus:text-primary-foreground focus:placeholder:text-primary-foreground data-[type=dayPeriod]:w-[calc(2.6ch+4px)] data-[type=year]:w-[calc(4ch+4px)]";

const LITERAL_SEGMENT = "px-px whitespace-pre text-muted-foreground";

function DateInput({
  className,
  ...props
}: Omit<React.ComponentProps<typeof DateInputPrimitive>, "className" | "children"> & {
  className?: string;
}) {
  return (
    <DateInputPrimitive
      className={cn(
        "flex h-8 w-full min-w-0 items-center rounded-lg border border-input bg-transparent px-2.5 py-1 text-base tabular-nums transition-colors has-focus-visible:border-ring has-focus-visible:ring-2 has-focus-visible:ring-ring data-disabled:cursor-not-allowed data-disabled:opacity-50 data-invalid:border-destructive data-invalid:ring-3 data-invalid:ring-destructive/20 md:text-sm dark:bg-input/30 dark:data-invalid:border-destructive/50 dark:data-invalid:ring-destructive/40",
        className,
      )}
      {...props}
    >
      {({ segments }) =>
        segments.map((segment) => (
          <DateInputSegment
            key={segment.key}
            segment={segment}
            className={segment.editable ? EDITABLE_SEGMENT : LITERAL_SEGMENT}
          />
        ))
      }
    </DateInputPrimitive>
  );
}

export { DateInput };
