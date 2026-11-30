import type { Metadata } from "next";

export const metadata: Metadata = { title: "Como funciona" };

const STAGES = [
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
];

const SIGNALS = [
  [
    "Preço fora da curva",
    "Preço unitário pelo menos 3 vezes a mediana de 5 ou mais compras do mesmo código de catálogo (ou mesma descrição) e na mesma unidade, com z-score robusto (MAD) acima de 3,5.",
  ],
  [
    "Cadastro irregular",
    "O CNPJ do vencedor estava suspenso, inapto, baixado ou nulo antes da data da adjudicação, segundo o cadastro da Receita Federal.",
  ],
  [
    "Empresa recém-aberta",
    "O fornecedor iniciou atividades até 180 dias antes de vencer o item.",
  ],
  [
    "Contrato acima do adjudicado",
    "Os contratos com um fornecedor somam 25% ou mais acima do que lhe foi adjudicado naquela contratação.",
  ],
  [
    "Concentração em um fornecedor",
    "Um fornecedor concentra metade ou mais do valor adjudicado por uma unidade compradora, com pelo menos 5 adjudicações.",
  ],
];

export default function MethodologyPage() {
  return (
    <article className="stack-lg">
      <header className="stack">
        <h1>Como os dados chegam aqui</h1>
        <p style={{ fontSize: "var(--step-1)" }}>
          Um pipeline em lote lê só dados abertos oficiais, guarda a evidência de cada resposta e
          publica uma versão completa e testada por vez. Todo número desta aplicação pode ser
          rastreado até o registro da fonte.
        </p>
      </header>

      <section className="section" aria-labelledby="etapas">
        <h2 id="etapas">Etapas</h2>
        <ol className="records">
          {STAGES.map((stage, i) => (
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
        <h2 id="sinais-titulo">Sinais para revisão</h2>
        <div className="stack">
          <p className="note">
            Sinais são padrões estatísticos para revisão humana. Não são indícios de fraude nem de
            irregularidade, e não substituem o registro oficial. Compras urgentes, especificações
            de qualidade diferentes dentro de um mesmo código, lotes pequenos e empresas novas e
            legítimas explicam muitos deles.
          </p>
          <dl className="fields">
            {SIGNALS.map(([name, rule]) => (
              <div key={name} style={{ display: "contents" }}>
                <dt>{name}</dt>
                <dd>{rule}</dd>
              </div>
            ))}
          </dl>
          <p>
            Preços só são comparados dentro do mesmo grupo: mesmo código CATMAT/CATSER (ou a
            mesma descrição, quando não há código) e mesma unidade de fornecimento. Não há
            conversão de unidades.
          </p>
        </div>
      </section>

      <section className="section" aria-labelledby="fontes">
        <h2 id="fontes">Fontes e licenças</h2>
        <dl className="fields">
          <dt>PNCP</dt>
          <dd>
            <a href="https://pncp.gov.br">Portal Nacional de Contratações Públicas</a>, APIs
            públicas de consulta (Lei 14.133/2021, art. 174). Nenhuma licença explícita foi
            encontrada para o conjunto de dados; a fonte é sempre citada.
          </dd>
          <dt>Compras.gov.br</dt>
          <dd>
            <a href="https://dadosabertos.compras.gov.br">API de dados abertos</a> e arquivos
            CSV oficiais (MGI/Seges), com declaração de reutilização livre.
          </dd>
          <dt>Cadastro CNPJ</dt>
          <dd>
            Dados abertos da Receita Federal, release mensal; licença Creative Commons
            Attribution conforme o catálogo dados.gov.br.
          </dd>
        </dl>
      </section>

      <section className="section" aria-labelledby="privacidade">
        <h2 id="privacidade">Dados pessoais</h2>
        <p>
          Fornecedores pessoas físicas aparecem só como “pessoa física”: CPF e nome ficam fora da
          base pública. O CPF que o cadastro embute no nome de empresários individuais é
          removido, sócios não são baixados e endereços e telefones do cadastro não são
          guardados.
        </p>
      </section>

      <section className="section" aria-labelledby="limites">
        <h2 id="limites">Limites</h2>
        <ul className="stack" style={{ paddingLeft: "1.1rem", margin: 0 }}>
          <li>A cobertura é a janela ingerida, mostrada na página inicial, não o histórico nacional.</li>
          <li>Os fatos do cadastro CNPJ são os do release mensal usado, não os da data de cada compra.</li>
          <li>Itens do PNCP não trazem vínculo com o catálogo federal; seus preços são comparados por descrição idêntica.</li>
          <li>A busca por significado usa um modelo pequeno, avaliado com consultas rotuladas pelo catálogo oficial.</li>
        </ul>
      </section>
    </article>
  );
}
