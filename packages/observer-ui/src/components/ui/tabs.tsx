import type { ReactNode } from "react"

export type TabOption<T extends string> = { value: T; label: string; icon: ReactNode }

export function Tabs<T extends string>({ label, options, value, onChange }: { label: string; options: TabOption<T>[]; value: T; onChange: (value: T) => void }) {
    return (
        <div role="tablist" aria-label={label} className="flex gap-5 border-b">
            {options.map(option => (
                <button
                    key={option.value}
                    type="button"
                    role="tab"
                    aria-selected={option.value === value}
                    onClick={() => onChange(option.value)}
                    className="-mb-px flex items-center gap-2 border-b-2 border-transparent pt-1 pb-2.5 text-[13px] font-medium text-muted-foreground transition-colors outline-none hover:text-foreground focus-visible:text-foreground aria-selected:border-foreground aria-selected:text-foreground [&_svg]:size-4"
                >
                    {option.icon}
                    {option.label}
                </button>
            ))}
        </div>
    )
}
