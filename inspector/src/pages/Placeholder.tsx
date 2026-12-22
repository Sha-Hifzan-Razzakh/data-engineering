// A screen that a later PR of the stack builds (spec section 4).
export default function Placeholder({ title, pr, what }: { title: string; pr: string; what: string }) {
  return (
    <>
      <h2>{title}</h2>
      <p className="lede">{what}</p>
      <div className="panel">
        <p className="muted" style={{ margin: 0 }}>
          This screen is built in <strong>{pr}</strong>. The shell, the API client, the fixtures and the shared components are in place.
        </p>
      </div>
    </>
  );
}
