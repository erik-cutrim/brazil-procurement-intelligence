import Link from "next/link";

export function Unavailable({ what }: { what: string }) {
  return (
    <div className="stack">
      <h1>{what} indisponível</h1>
      <p>
        A API não respondeu ou ainda não há dados publicados. Tente de novo em alguns minutos; a
        publicação diária troca o banco inteiro de uma vez, sem deixar dados pela metade.
      </p>
      <p>
        <Link href="/metodologia">Entenda como os dados chegam aqui</Link>
      </p>
    </div>
  );
}
