import { cookies, headers } from "next/headers";

import { type Locale, LOCALE_COOKIE, pickLocale } from "@/lib/i18n";

export const THEME_COOKIE = "theme";
export type Theme = "light" | "dark";

/** The interface language of this request: the visitor's choice, else the browser's. */
export async function getLocale(): Promise<Locale> {
  const [cookieStore, headerList] = await Promise.all([cookies(), headers()]);
  return pickLocale(cookieStore.get(LOCALE_COOKIE)?.value, headerList.get("accept-language"));
}

/** The theme the visitor chose, or undefined to follow the operating system. */
export async function getTheme(): Promise<Theme | undefined> {
  const value = (await cookies()).get(THEME_COOKIE)?.value;
  return value === "light" || value === "dark" ? value : undefined;
}
