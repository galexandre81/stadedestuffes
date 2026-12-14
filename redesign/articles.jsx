/* global React, ReactDOM */
const { useState, useMemo } = React;

const DISCIPLINES = [
  { key: 'all', label: 'Toutes disciplines' },
  { key: 'biathlon', label: 'Biathlon' },
  { key: 'fond', label: 'Ski de fond' },
  { key: 'combine', label: 'Combiné' },
  { key: 'saut', label: 'Saut à ski' },
  { key: 'para', label: 'Para' },
];

function articleMatchesDiscipline(a, key) {
  if (key === 'all') return true;
  const tags = (a.sport_tags || []).map(t => String(t).toLowerCase());
  return tags.includes(key);
}

function ArticleCard({ a }) {
  const Tag = a.url ? 'a' : 'div';
  const linkProps = a.url ? { href: a.url, target: '_blank', rel: 'noopener noreferrer' } : {};
  return (
    <Tag className={'news-item' + (a.image_url ? '' : ' no-photo')} {...linkProps}>
      {a.image_url && (
        <div className="thumb has-photo">
          <img src={a.image_url} alt="" className="photo-img" />
        </div>
      )}
      <div className="meta">
        <span className="source">{a.source_name}</span>
        <span>·</span>
        <span>{window.fmtArticleDate(a.published_at)}</span>
        {a.mentions_tuffes && <><span>·</span><span style={{ color: 'var(--accent)' }}>Mentionne les Tuffes</span></>}
      </div>
      <h3>{a.title}</h3>
      <p>{a.summary}</p>
    </Tag>
  );
}

function ArticlesPage() {
  const [, forceRender] = React.useReducer(x => x + 1, 0);
  React.useEffect(() => {
    // L'écoute reste en place : « Réessayer » relance un chargement plus tard.
    const handler = () => forceRender();
    window.addEventListener('stt-data-ready', handler);
    forceRender();
    return () => window.removeEventListener('stt-data-ready', handler);
  }, []);

  const articles = window.STT_ARTICLES || [];
  const [discipline, setDiscipline] = useState('all');
  const [tuffesOnly, setTuffesOnly] = useState(false);
  const [source, setSource] = useState('all');

  const sources = useMemo(() => {
    const set = new Set(articles.map(a => a.source_name).filter(Boolean));
    return ['all', ...Array.from(set).sort()];
  }, [articles]);

  const filtered = useMemo(() => {
    return articles.filter(a => {
      if (!articleMatchesDiscipline(a, discipline)) return false;
      if (tuffesOnly && !a.mentions_tuffes) return false;
      if (source !== 'all' && a.source_name !== source) return false;
      return true;
    });
  }, [articles, discipline, tuffesOnly, source]);

  return (
    <>
      <window.SkipLink />
      <window.Disclaimer />
      <window.Nav active="articles" />
      <main id="contenu" tabIndex={-1}>

      <section className="page-hero">
        <div className="page-hero-eyebrow">Actualités · Veille presse</div>
        <h1 className="page-hero-title">Actualités <em>nordiques</em></h1>
        <p className="page-hero-deck">
          Les articles publiés dans la presse française et locale autour du stade des Tuffes :
          biathlon, ski de fond, combiné nordique, saut à ski. Agrégés depuis NordicMag, FFS,
          Ski-Nordique et les sites des clubs jurassiens.
        </p>
      </section>

      <window.PagePhoto eager src="photos/jour-de-course-mars-2026"
        alt="Un drapeau français au premier plan, le stade et la foule le long de la piste"
        caption="Jour de course aux Tuffes, mars 2026." />

      <section className="section">
        <div className="filters">
          {DISCIPLINES.map(d => (
            <button key={d.key} type="button" className={'filter-btn' + (discipline === d.key ? ' active' : '')} aria-pressed={discipline === d.key} onClick={() => setDiscipline(d.key)}>{d.label}</button>
          ))}
          <button type="button" className={'filter-btn' + (tuffesOnly ? ' active' : '')} aria-pressed={tuffesOnly} onClick={() => setTuffesOnly(t => !t)}>Tuffes uniquement</button>
        </div>

        {sources.length > 2 && (
          <div className="filters" style={{ marginBottom: 32 }}>
            {sources.map(s => (
              <button key={s} type="button" className={'filter-btn' + (source === s ? ' active' : '')} aria-pressed={source === s} onClick={() => setSource(s)}>
                {s === 'all' ? 'Toutes sources' : s}
              </button>
            ))}
          </div>
        )}

        <div className="articles-grid">
          {filtered.map(a => <ArticleCard key={a.id || a.url} a={a} />)}
        </div>

        {filtered.length === 0 && (
          <div className="events-empty" role="status">
            {window.STT_LOADING ? (
              <p>Chargement des articles…</p>
            ) : window.STT_ERROR ? (
              <>
                <p>Les articles n'ont pas pu être chargés.</p>
                <button type="button" className="filter-btn" onClick={() => window.sttReloadData && window.sttReloadData()}>Réessayer</button>
              </>
            ) : articles.length === 0 ? (
              <p>Aucun article n'est publié pour le moment.</p>
            ) : (
              <>
                <p>Aucun article ne correspond à ces filtres.</p>
                <button type="button" className="filter-btn" onClick={() => { setDiscipline('all'); setTuffesOnly(false); setSource('all'); }}>Afficher tous les articles</button>
              </>
            )}
          </div>
        )}
      </section>

      </main>
      <window.Footer />
    </>
  );
}

const root = ReactDOM.createRoot(document.getElementById('root'));
root.render(<ArticlesPage />);
