import { defineTheme } from "@astryxdesign/core/theme";

// Astryx components in the site's own colours and fonts. Most values point at
// the tokens in ../tokens.css. The accent has the same name in both systems, so
// its value is repeated here.
export const ledgerTheme = defineTheme({
  name: "ledger",
  tokens: {
    "--color-accent": ["oklch(29% 0.065 158)", "oklch(88% 0.17 122)"],
    "--color-on-accent": "var(--color-accent-ink)",
    "--color-text-accent": "var(--color-accent)",
    "--color-icon-accent": "var(--color-accent)",
    "--color-text-primary": "var(--color-ink)",
    "--color-text-secondary": "var(--color-muted)",
    "--color-icon-primary": "var(--color-ink)",
    "--color-icon-secondary": "var(--color-muted)",
    "--color-background-body": "var(--color-paper)",
    "--color-background-surface": "var(--color-paper)",
    "--color-background-card": "var(--color-paper)",
    "--color-border": "var(--color-rule)",
    "--color-error-muted": "var(--color-rust)",
    "--color-on-error-muted": "var(--color-rust-ink)",
    "--font-family-body": "var(--font-body)",
    "--font-family-heading": "var(--font-display)",
    "--font-family-code": "var(--font-body)",
  },
  components: {
    button: {
      base: {
        height: "auto",
        minHeight: "52px",
        paddingInline: "var(--space-lg)",
        borderWidth: "var(--rule-bar)",
        borderStyle: "solid",
        borderColor: "currentColor",
        borderRadius: "var(--radius-pill)",
        fontFamily: "var(--font-body)",
        fontSize: "var(--text-md)",
        fontWeight: "600",
        whiteSpace: "nowrap",
      },
      "variant:primary": { borderColor: "var(--color-accent)" },
      "variant:secondary": { backgroundColor: "transparent", color: "var(--color-ink)" },
      "size:sm": { minHeight: "44px", paddingInline: "var(--space-md)", fontSize: "var(--text-sm)" },
    },
    "status-dot": {
      base: { width: "10px", height: "10px", flexShrink: "0" },
      "variant:accent": { backgroundColor: "var(--color-desk)" },
      "variant:neutral": { backgroundColor: "var(--color-muted)" },
      "variant:warning": { backgroundColor: "var(--color-rust)" },
      "variant:error": { backgroundColor: "var(--color-rust-ink)" },
    },
  },
});
