import type { Metadata } from "next";
import { Archivo } from "next/font/google";
import Link from "next/link";

import { LanguageSwitch } from "@/components/LanguageSwitch";
import { ThemeToggle } from "@/components/ThemeToggle";
import { COMMON } from "@/lib/i18n";
import { getLocale, getTheme } from "@/lib/locale";

import "./globals.css";

// Self-hosted at build time by next/font (no request to a font CDN at runtime).
const archivo = Archivo({
  subsets: ["latin"],
  axes: ["wdth"],
  variable: "--font-archivo",
  display: "swap",
});

export async function generateMetadata(): Promise<Metadata> {
  const t = COMMON[await getLocale()];
  return {
    title: { default: t.siteName, template: `%s · ${t.siteName}` },
    description: t.description,
  };
}

export default async function RootLayout({ children }: LayoutProps<"/">) {
  const [locale, theme] = await Promise.all([getLocale(), getTheme()]);
  const t = COMMON[locale];
  return (
    <html lang={locale} data-theme={theme} className={archivo.variable}>
      <body>
        <a className="skip" href="#conteudo">
          {t.skip}
        </a>
        <div className="utility" role="region" aria-label={t.preferences}>
          <div className="wrap">
            <ThemeToggle labels={t.theme} />
            <LanguageSwitch locale={locale} labels={t.language} />
          </div>
        </div>
        <header className="masthead">
          <div className="wrap">
            <Link href="/" className="brand">
              {t.brand[0]} <span>{t.brand[1]}</span>
            </Link>
            <nav className="nav" aria-label={t.sections}>
              <Link href="/busca">{t.nav.search}</Link>
              <Link href="/sinais">{t.nav.signals}</Link>
              <Link href="/metodologia">{t.nav.method}</Link>
            </nav>
          </div>
        </header>
        <main id="conteudo">
          <div className="wrap">{children}</div>
        </main>
        <footer className="footer">
          <div className="wrap">
            <p>
              {t.footerData[0]} <a href="https://pncp.gov.br">PNCP</a>,{t.footerData[1] ? ` ${t.footerData[1]} ` : " "}
              <a href="https://dadosabertos.compras.gov.br">Compras.gov.br</a> {t.footerData[2]}{" "}
              {t.footerSource}
            </p>
            <p>
              {t.footerSignals} <Link href="/metodologia">{t.footerMethod}</Link>.
            </p>
          </div>
        </footer>
      </body>
    </html>
  );
}
