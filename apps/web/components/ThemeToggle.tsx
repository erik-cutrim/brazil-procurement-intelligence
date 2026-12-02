"use client";

import { useEffect, useState } from "react";

type Theme = "light" | "dark";

const ICONS: Record<Theme, React.ReactNode> = {
  light: (
    <svg viewBox="0 0 20 20" width="18" height="18" aria-hidden="true">
      <circle cx="10" cy="10" r="3.6" fill="none" stroke="currentColor" strokeWidth="1.6" />
      <path
        d="M10 1.8v2.1M10 16.1v2.1M1.8 10h2.1M16.1 10h2.1M4.2 4.2l1.5 1.5M14.3 14.3l1.5 1.5M4.2 15.8l1.5-1.5M14.3 5.7l1.5-1.5"
        stroke="currentColor"
        strokeWidth="1.6"
        strokeLinecap="round"
      />
    </svg>
  ),
  dark: (
    <svg viewBox="0 0 20 20" width="18" height="18" aria-hidden="true">
      <path
        d="M15.9 12.6A6.7 6.7 0 0 1 7.4 4.1a6.7 6.7 0 1 0 8.5 8.5Z"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.6"
        strokeLinejoin="round"
      />
    </svg>
  ),
};

function applyTheme(theme: Theme) {
  document.documentElement.dataset.theme = theme;
  document.cookie = `theme=${theme}; path=/; max-age=31536000; SameSite=Lax`;
}

/**
 * Light or dark. Until the visitor chooses, the page follows the operating system (the CSS
 * reads prefers-color-scheme); a choice is kept in a cookie so the server renders it next time.
 */
export function ThemeToggle({ labels }: { labels: { label: string; light: string; dark: string } }) {
  // Unknown on the server (it depends on the OS); read once mounted, for aria-pressed.
  const [active, setActive] = useState<Theme | null>(null);

  useEffect(() => {
    const root = document.documentElement;
    const media = window.matchMedia("(prefers-color-scheme: dark)");
    const read = () => {
      const chosen = root.dataset.theme;
      setActive(chosen === "light" || chosen === "dark" ? chosen : media.matches ? "dark" : "light");
    };
    read();
    media.addEventListener("change", read);
    return () => media.removeEventListener("change", read);
  }, []);

  function choose(theme: Theme) {
    applyTheme(theme);
    setActive(theme);
  }

  return (
    <div className="theme-box" role="group" aria-label={labels.label}>
      {(["light", "dark"] as const).map((theme) => (
        <button
          key={theme}
          type="button"
          className="theme-option"
          data-value={theme}
          aria-pressed={active === null ? undefined : active === theme}
          title={labels[theme]}
          onClick={() => choose(theme)}
        >
          {ICONS[theme]}
          <span className="visually-hidden">{labels[theme]}</span>
        </button>
      ))}
    </div>
  );
}
