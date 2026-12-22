export function LoadingSkeleton() {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 18 }}>
      <section className="hero-bento">
        <div className="carbon-card" style={{ minHeight: 138, justifyContent: 'center', alignItems: 'center' }}>
          <div className="orbit-loader" />
          <span className="micro-label" style={{ color: 'var(--orange)', marginTop: 6 }}>
            Syncing Stream
          </span>
        </div>
        <div className="orange-hero-panel" style={{ minHeight: 138 }}>
          {[0, 1, 2, 3].map((i) => (
            <div key={i} className="orange-subtile" style={{ opacity: 0.7 }}>
              <div className="skeleton" style={{ width: '55%', height: 10, opacity: 0.45 }} />
              <div className="skeleton" style={{ width: '75%', height: 34, opacity: 0.55 }} />
            </div>
          ))}
        </div>
      </section>

      <div className="city-grid">
        <div className="skeleton" style={{ height: 500 }} />
        <div className="skeleton" style={{ height: 500 }} />
      </div>
    </div>
  );
}
