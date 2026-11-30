import Link from "next/link";

export default function NotFound() {
  return (
    <div className="stack">
      <h1>Registro não encontrado</h1>
      <p>
        Este endereço não corresponde a nenhum registro da publicação atual. Os identificadores
        mudam só quando a fonte muda o registro; volte à busca para encontrá-lo de novo.
      </p>
      <p>
        <Link href="/busca">Buscar contratações</Link>
      </p>
    </div>
  );
}
