import * as React from "react";
import {
  DialogContent as DialogContentPrimitive,
  DialogDescription as DialogDescriptionPrimitive,
  DialogTitle as DialogTitlePrimitive,
} from "@ui-sdk/react/dialog";
import { cn } from "cn";
import { XIcon } from "lucide-react";

import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogClose,
  DialogOverlay,
  DialogTrigger,
  renderChildren,
  type ContentProps,
} from "@/components/ui/dialog";

const Sheet = Dialog;
const SheetTrigger = DialogTrigger;
const SheetClose = DialogClose;

function SheetContent<Payload = unknown>({
  className,
  children,
  side = "right",
  showCloseButton = true,
  ...props
}: ContentProps<Payload> & {
  side?: "top" | "right" | "bottom" | "left";
}) {
  return (
    <>
      <DialogOverlay className="duration-150" />
      <DialogContentPrimitive<Payload>
        data-side={side}
        className={cn(
          "fixed inset-auto m-0 flex max-h-none max-w-none flex-col gap-4 overflow-hidden bg-popover bg-clip-padding text-sm text-popover-foreground shadow-lg transition-[opacity,translate] duration-200 ease-[cubic-bezier(0.32,0.72,0,1)] outline-none data-ending-style:opacity-0 data-ending-style:duration-150 data-starting-style:opacity-0 data-[side=bottom]:inset-x-0 data-[side=bottom]:bottom-0 data-[side=bottom]:h-auto data-[side=bottom]:rounded-t-xl data-[side=bottom]:border-t data-[side=left]:inset-y-0 data-[side=left]:left-0 data-[side=left]:h-full data-[side=left]:w-3/4 data-[side=left]:rounded-r-xl data-[side=left]:border-r data-[side=right]:inset-y-0 data-[side=right]:right-0 data-[side=right]:h-full data-[side=right]:w-3/4 data-[side=right]:rounded-l-xl data-[side=right]:border-l data-[side=top]:inset-x-0 data-[side=top]:top-0 data-[side=top]:h-auto data-[side=top]:rounded-b-xl data-[side=top]:border-b data-[side=left]:sm:max-w-sm data-[side=right]:sm:max-w-sm motion-safe:data-[side=bottom]:data-ending-style:translate-y-[2.5rem] motion-safe:data-[side=bottom]:data-starting-style:translate-y-[2.5rem] motion-safe:data-[side=left]:data-ending-style:translate-x-[-2.5rem] motion-safe:data-[side=left]:data-starting-style:translate-x-[-2.5rem] motion-safe:data-[side=right]:data-ending-style:translate-x-[2.5rem] motion-safe:data-[side=right]:data-starting-style:translate-x-[2.5rem] motion-safe:data-[side=top]:data-ending-style:translate-y-[-2.5rem] motion-safe:data-[side=top]:data-starting-style:translate-y-[-2.5rem]",
          className,
        )}
        {...props}
      >
        {(state) => (
          <>
            {renderChildren(children, state)}
            {showCloseButton && (
              <DialogClose
                render={
                  <Button variant="ghost" className="absolute top-3 right-3" size="icon-sm" />
                }
              >
                <XIcon />
                <span className="sr-only">Close</span>
              </DialogClose>
            )}
          </>
        )}
      </DialogContentPrimitive>
    </>
  );
}

function SheetHeader({ className, ...props }: React.ComponentProps<"div">) {
  return (
    <div
      data-slot="sheet-header"
      className={cn("flex flex-col gap-0.5 p-4", className)}
      {...props}
    />
  );
}

function SheetFooter({ className, ...props }: React.ComponentProps<"div">) {
  return (
    <div
      data-slot="sheet-footer"
      className={cn("mt-auto flex flex-col gap-2 p-4", className)}
      {...props}
    />
  );
}

function SheetTitle({ className, ...props }: React.ComponentProps<typeof DialogTitlePrimitive>) {
  return (
    <DialogTitlePrimitive
      className={cn("text-base font-medium text-foreground", className)}
      {...props}
    />
  );
}

function SheetDescription({
  className,
  ...props
}: React.ComponentProps<typeof DialogDescriptionPrimitive>) {
  return (
    <DialogDescriptionPrimitive
      className={cn("text-sm text-muted-foreground", className)}
      {...props}
    />
  );
}

export {
  Sheet,
  SheetTrigger,
  SheetClose,
  SheetContent,
  SheetHeader,
  SheetFooter,
  SheetTitle,
  SheetDescription,
};
