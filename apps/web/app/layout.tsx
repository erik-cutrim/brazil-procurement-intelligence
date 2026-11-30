import type { Metadata } from "next";
import { Archivo } from "next/font/google";
import Link from "next/link";

import "./globals.css";

// Self-hosted at build time by next/font (no request to a font CDN at runtime).
const archivo = Archivo({
  subsets: ["latin"],
  axes: ["wdth"],
  variable: "--font-archivo",
  display: "swap",
});

export const metadata: Metadata = {
  title: {
    default: "Compras públicas, rastreáveis",
    template: "%s · Compras públicas, rastreáveis",
  },
  description:
    "Busca e análise das contratações públicas brasileiras a partir dos dados abertos do PNCP, " +
    "do Compras.gov.br e do cadastro CNPJ, com cada fato ligado à fonte oficial.",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="pt-BR" className={archivo.variable}>
      <body>
        <a className="skip" href="#conteudo">
          Ir para o conteúdo
        </a>
        <header className="masthead">
          <div className="wrap">
            <Link href="/" className="brand">
              Compras públicas <span>rastreáveis</span>
            </Link>
            <nav className="nav" aria-label="Seções">
              <Link href="/busca">Buscar</Link>
              <Link href="/sinais">Sinais para revisão</Link>
              <Link href="/metodologia">Como funciona</Link>
            </nav>
          </div>
        </header>
        <main id="conteudo">
          <div className="wrap">{children}</div>
        </main>
        <footer className="footer">
          <div className="wrap">
            <p>
              Dados abertos do <a href="https://pncp.gov.br">PNCP</a>, do{" "}
              <a href="https://dadosabertos.compras.gov.br">Compras.gov.br</a> e do cadastro CNPJ
              da Receita Federal. Cada registro aponta para a fonte oficial; nenhum fato é gerado
              por IA.
            </p>
            <p>
              Sinais são padrões estatísticos para revisão humana, não indícios de fraude.{" "}
              <Link href="/metodologia">Veja o método</Link>.
            </p>
          </div>
        </footer>
      </body>
    </html>
  );
}
