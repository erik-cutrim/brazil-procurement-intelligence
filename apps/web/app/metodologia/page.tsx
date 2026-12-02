import type { Metadata } from "next";

import type { Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";

const COPY = {
  "pt-BR": {
    title: "Como funciona",
    heading: "Como os dados chegam aqui",
    lead:
      "Um pipeline em lote lê só dados abertos oficiais, guarda a evidência de cada resposta e " +
      "publica uma versão completa e testada por vez. Todo número desta aplicação pode ser " +
      "rastreado até o registro da fonte.",
    stagesTitle: "Etapas",
    stages: [
      {
        name: "Raw",
        what: "As respostas das APIs oficiais e os arquivos do CNPJ, guardados exatamente como chegaram, com SHA-256 e horário da coleta.",
      },
      {
        name: "Bronze",
        what: "Contratos executáveis por fonte: cada campo é tipado e validado. O que não passa vai para quarentena e é contado; nada some em silêncio.",
      },
      {
        name: "Silver",
        what: "PNCP, Compras.gov.br e cadastro CNPJ viram entidades canônicas (Spark local). Registros de fontes diferentes só se juntam por identificador oficial, nunca por semelhança.",
      },
      {
        name: "Gold",
        what: "Modelos dbt sobre DuckDB montam as tabelas desta página, as referências de preço e os sinais, com testes de dados que bloqueiam a publicação se falharem.",
      },
      {
        name: "Publicação",
        what: "Um schema novo é carregado e conferido no PostgreSQL e trocado com o anterior em uma única transação: quem consulta nunca vê dados pela metade.",
      },
      {
        name: "Busca",
        what: "Texto em português sem acentos (PostgreSQL) combinado, por Reciprocal Rank Fusion, com embeddings calculados localmente em CPU (pgvector). Nenhum texto é gerado por IA.",
      },
    ],
    signalsTitle: "Sinais para revisão",
    signalsNote:
      "Sinais são padrões estatísticos para revisão humana. Não são indícios de fraude nem de " +
      "irregularidade, e não substituem o registro oficial. Compras urgentes, especificações de " +
      "qualidade diferentes dentro de um mesmo código, lotes pequenos e empresas novas e " +
      "legítimas explicam muitos deles.",
    signals: [
      [
        "Preço fora da curva",
        "Preço unitário pelo menos 3 vezes a mediana de 5 ou mais compras do mesmo código de catálogo (ou mesma descrição) e na mesma unidade, com z-score robusto (MAD) acima de 3,5.",
      ],
      [
        "Cadastro irregular",
        "O CNPJ do vencedor estava suspenso, inapto, baixado ou nulo antes da data da adjudicação, segundo o cadastro da Receita Federal.",
      ],
      ["Empresa recém-aberta", "O fornecedor iniciou atividades até 180 dias antes de vencer o item."],
      [
        "Contrato acima do adjudicado",
        "Os contratos com um fornecedor somam 25% ou mais acima do que lhe foi adjudicado naquela contratação.",
      ],
      [
        "Concentração em um fornecedor",
        "Um fornecedor concentra metade ou mais do valor adjudicado por uma unidade compradora, com pelo menos 5 adjudicações.",
      ],
    ],
    pricesRule:
      "Preços só são comparados dentro do mesmo grupo: mesmo código CATMAT/CATSER (ou a mesma " +
      "descrição, quando não há código) e mesma unidade de fornecimento. Não há conversão de unidades.",
    sourcesTitle: "Fontes e licenças",
    pncpLink: "Portal Nacional de Contratações Públicas",
    pncp:
      ", APIs públicas de consulta (Lei 14.133/2021, art. 174). Nenhuma licença explícita foi " +
      "encontrada para o conjunto de dados; a fonte é sempre citada.",
    comprasLink: "API de dados abertos",
    compras: " e arquivos CSV oficiais (MGI/Seges), com declaração de reutilização livre.",
    cnpjTerm: "Cadastro CNPJ",
    cnpj:
      "Dados abertos da Receita Federal, release mensal; licença Creative Commons Attribution " +
      "conforme o catálogo dados.gov.br.",
    privacyTitle: "Dados pessoais",
    privacy:
      "Fornecedores pessoas físicas aparecem só como “pessoa física”: CPF e nome ficam fora da " +
      "base pública. O CPF que o cadastro embute no nome de empresários individuais é removido, " +
      "sócios não são baixados e endereços e telefones do cadastro não são guardados.",
    limitsTitle: "Limites",
    limits: [
      "A cobertura é a janela ingerida, mostrada na página inicial, não o histórico nacional.",
      "Os fatos do cadastro CNPJ são os do release mensal usado, não os da data de cada compra.",
      "Itens do PNCP não trazem vínculo com o catálogo federal; seus preços são comparados por descrição idêntica.",
      "A busca por significado usa um modelo pequeno, avaliado com consultas rotuladas pelo catálogo oficial.",
    ],
  },
  en: {
    title: "How it works",
    heading: "How the data gets here",
    lead:
      "A batch pipeline reads only official open data, keeps the evidence of every response and " +
      "publishes one complete, tested version at a time. Every number in this application can be " +
      "traced back to the source record.",
    stagesTitle: "Stages",
    stages: [
      {
        name: "Raw",
        what: "The responses of the official APIs and the CNPJ files, kept exactly as they arrived, with their SHA-256 and fetch time.",
      },
      {
        name: "Bronze",
        what: "Executable contracts per source: every field is typed and validated. What fails goes to quarantine and is counted; nothing disappears silently.",
      },
      {
        name: "Silver",
        what: "PNCP, Compras.gov.br and the CNPJ register become canonical entities (local Spark). Records from different sources are joined only by official identifier, never by similarity.",
      },
      {
        name: "Gold",
        what: "dbt models on DuckDB build the tables behind these pages, the price references and the signals, with data tests that block publication when they fail.",
      },
      {
        name: "Publication",
        what: "A new schema is loaded and checked in PostgreSQL and swapped with the previous one in a single transaction: readers never see half-loaded data.",
      },
      {
        name: "Search",
        what: "Accent-insensitive Portuguese full text (PostgreSQL) combined, by Reciprocal Rank Fusion, with embeddings computed locally on CPU (pgvector). No text is generated by AI.",
      },
    ],
    signalsTitle: "Review signals",
    signalsNote:
      "Signals are statistical patterns for human review. They are not evidence of fraud or " +
      "wrongdoing, and they do not replace the official record. Urgent purchases, different " +
      "quality specifications under the same code, small lots and new, legitimate companies " +
      "explain many of them.",
    signals: [
      [
        "Price off the curve",
        "Unit price at least 3 times the median of 5 or more purchases with the same catalogue code (or the same description) and the same unit, with a robust z-score (MAD) above 3.5.",
      ],
      [
        "Irregular registration",
        "The winner's CNPJ was suspended, unfit, closed or null before the award date, according to the Receita Federal register.",
      ],
      ["Newly opened company", "The supplier started trading up to 180 days before winning the item."],
      [
        "Contract above award",
        "The contracts with a supplier add up to 25% or more above what it was awarded in that procurement.",
      ],
      [
        "Supplier concentration",
        "One supplier holds half or more of the amount a buying unit awarded, with at least 5 awards.",
      ],
    ],
    pricesRule:
      "Prices are compared only within the same group: the same CATMAT/CATSER code (or the same " +
      "description, when there is no code) and the same unit of supply. Units are never converted.",
    sourcesTitle: "Sources and licences",
    pncpLink: "National Public Procurement Portal",
    pncp:
      ", public query APIs (Law 14.133/2021, art. 174). No explicit licence was found for the " +
      "dataset; the source is always cited.",
    comprasLink: "Open data API",
    compras: " and official CSV files (MGI/Seges), with a declaration of free reuse.",
    cnpjTerm: "CNPJ register",
    cnpj:
      "Receita Federal open data, monthly release; Creative Commons Attribution licence according " +
      "to the dados.gov.br catalogue.",
    privacyTitle: "Personal data",
    privacy:
      "Suppliers who are natural persons appear only as “natural person”: their CPF and name stay " +
      "out of the public database. The CPF that the register embeds in individual entrepreneurs' " +
      "company names is removed, shareholders are not downloaded, and register addresses and " +
      "phone numbers are not kept.",
    limitsTitle: "Limits",
    limits: [
      "Coverage is the ingested window, shown on the home page, not the national history.",
      "CNPJ register facts are those of the monthly release used, not those on the date of each purchase.",
      "PNCP items carry no link to the federal catalogue; their prices are compared by identical description.",
      "Search by meaning uses a small model, evaluated with queries labelled by the official catalogue.",
    ],
  },
} satisfies Record<Locale, unknown>;

export async function generateMetadata(): Promise<Metadata> {
  return { title: COPY[await getLocale()].title };
}

export default async function MethodologyPage() {
  const t = COPY[await getLocale()];
  return (
    <article className="stack-lg">
      <header className="stack">
        <h1>{t.heading}</h1>
        <p style={{ fontSize: "var(--step-1)" }}>{t.lead}</p>
      </header>

      <section className="section" aria-labelledby="etapas">
        <h2 id="etapas">{t.stagesTitle}</h2>
        <ol className="records">
          {t.stages.map((stage, i) => (
            <li key={stage.name} className="record" style={{ gridTemplateColumns: "3rem 1fr" }}>
              <span className="protocol" aria-hidden="true">
                {i + 1}
              </span>
              <div>
                <h3>{stage.name}</h3>
                <p>{stage.what}</p>
              </div>
            </li>
          ))}
        </ol>
      </section>

      <section className="section" aria-labelledby="sinais" id="sinais">
        <h2 id="sinais-titulo">{t.signalsTitle}</h2>
        <div className="stack">
          <p className="note">{t.signalsNote}</p>
          <dl className="fields">
            {t.signals.map(([name, rule]) => (
              <div key={name} style={{ display: "contents" }}>
                <dt>{name}</dt>
                <dd>{rule}</dd>
              </div>
            ))}
          </dl>
          <p>{t.pricesRule}</p>
        </div>
      </section>

      <section className="section" aria-labelledby="fontes">
        <h2 id="fontes">{t.sourcesTitle}</h2>
        <dl className="fields">
          <dt>PNCP</dt>
          <dd>
            <a href="https://pncp.gov.br">{t.pncpLink}</a>
            {t.pncp}
          </dd>
          <dt>Compras.gov.br</dt>
          <dd>
            <a href="https://dadosabertos.compras.gov.br">{t.comprasLink}</a>
            {t.compras}
          </dd>
          <dt>{t.cnpjTerm}</dt>
          <dd>{t.cnpj}</dd>
        </dl>
      </section>

      <section className="section" aria-labelledby="privacidade">
        <h2 id="privacidade">{t.privacyTitle}</h2>
        <p>{t.privacy}</p>
      </section>

      <section className="section" aria-labelledby="limites">
        <h2 id="limites">{t.limitsTitle}</h2>
        <ul className="stack" style={{ paddingLeft: "1.1rem", margin: 0 }}>
          {t.limits.map((limit) => (
            <li key={limit}>{limit}</li>
          ))}
        </ul>
      </section>
    </article>
  );
}
