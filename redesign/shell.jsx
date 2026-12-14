// Shared header + footer for sub-pages.
// Pages render <Disclaimer />, <Nav active="..." />, page content, then <Footer />.

const MONTHS_LONG_SHELL = ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août', 'septembre', 'octobre', 'novembre', 'décembre'];

window.fmtArticleDate = function (s) {
  if (!s) return '';
  const d = new Date(s + (s.length === 10 ? 'T12:00:00' : ''));
  if (isNaN(d)) return '';
  return `${d.getDate()} ${MONTHS_LONG_SHELL[d.getMonth()]} ${d.getFullYear()}`;
};

// Thème clair ou sombre, gardé sous la clé `stt.tweaks` : le choix suit le
// visiteur de page en page. Chaque page l'applique déjà dans
// son <head>, avant l'affichage ; on le refait ici pour une page servie depuis
// un cache plus ancien que ce script.
const THEME_KEY_SHELL = 'stt.tweaks';
function storedThemeShell() {
  try {
    const t = JSON.parse(localStorage.getItem(THEME_KEY_SHELL) || '{}').theme;
    return t === 'dark' || t === 'light' ? t : null;
  } catch (e) { return null; }
}
(function () {
  const t = storedThemeShell();
  if (t) document.documentElement.setAttribute('data-theme', t);
})();

window.ThemeToggle = function () {
  const current = () => (document.documentElement.getAttribute('data-theme') === 'dark' ? 'dark' : 'light');
  const [theme, setTheme] = React.useState(current);
  React.useEffect(() => {
    // Un autre onglet a changé le thème : cet onglet suit.
    const onStorage = (e) => {
      if (e.key !== THEME_KEY_SHELL) return;
      const t = storedThemeShell() || 'dark';
      document.documentElement.setAttribute('data-theme', t);
      setTheme(t);
    };
    window.addEventListener('storage', onStorage);
    return () => window.removeEventListener('storage', onStorage);
  }, []);
  const toggle = () => {
    const next = theme === 'dark' ? 'light' : 'dark';
    document.documentElement.setAttribute('data-theme', next);
    try {
      const stored = JSON.parse(localStorage.getItem(THEME_KEY_SHELL) || '{}');
      localStorage.setItem(THEME_KEY_SHELL, JSON.stringify({ ...stored, theme: next }));
    } catch (e) { /* stockage refusé : le thème vaut pour cette page seulement */ }
    setTheme(next);
  };
  return (
    <button type="button" className="icon-btn" onClick={toggle} aria-label={theme === 'dark' ? 'Passer au thème clair' : 'Passer au thème sombre'}>
      {theme === 'dark' ? (
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M4.93 19.07l1.41-1.41M17.66 6.34l1.41-1.41"/></svg>
      ) : (
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg>
      )}
    </button>
  );
};

// Une photo du site : WebP d'abord, JPEG en secours. `base` sans suffixe ; les
// fichiers `-800` et `-1600` existent en .webp et en .jpg dans photos/.
// `width` et `height` réservent la place avant le chargement (pas de saut de page).
window.Pic = function ({ base, alt, sizes, width, height, eager, className }) {
  return (
    <picture>
      <source type="image/webp" srcSet={`${base}-800.webp 800w, ${base}-1600.webp 1600w`} sizes={sizes} />
      <img src={`${base}-800.jpg`} srcSet={`${base}-800.jpg 800w, ${base}-1600.jpg 1600w`} sizes={sizes}
        alt={alt} width={width} height={height} className={className}
        loading={eager ? 'eager' : 'lazy'} fetchpriority={eager ? 'high' : undefined} decoding="async" />
    </picture>
  );
};

// Photo de page avec sa légende. `eager` pour la première photo d'une page.
window.PagePhoto = function ({ src, alt, caption, eager, width = 1600, height = 720 }) {
  return (
    <figure className="page-photo">
      <window.Pic base={src} alt={alt} sizes="(max-width: 1280px) 100vw, 1200px" width={width} height={height} eager={eager} />
      <figcaption>{caption}</figcaption>
    </figure>
  );
};

// `href` : pour une page qui déclare <base href="/"> (pages d'épreuve, page
// introuvable), où « #contenu » seul renverrait vers l'accueil.
window.SkipLink = function ({ href }) {
  return <a className="skip-link" href={href || '#contenu'}>Aller au contenu</a>;
};

window.Disclaimer = function () {
  return (
    <div className="disclaimer">
      Site indépendant — sans lien avec le CNSNMM ou l'ENSM. Données agrégées depuis les sources publiques.&nbsp;
      <a href="https://cnsnmm.sports.gouv.fr/" target="_blank" rel="noopener">Site officiel</a>
    </div>
  );
};

window.Nav = function ({ active }) {
  const link = (key, href, label) => (
    <a className={'nav-link' + (active === key ? ' active' : '')} href={href} aria-current={active === key ? 'page' : undefined}>{label}</a>
  );
  return (
    <nav className="nav" aria-label="Navigation principale">
      <div className="brand">
        <a href="./" className="brand-link">
          <span className="brand-name">Les Tuffes</span>
          <span className="brand-sub">Stade nordique · Prémanon</span>
        </a>
      </div>
      <div className="nav-links">
        {link('calendrier', './', 'Calendrier')}
        {link('articles', 'articles.html', 'Actualités')}
        {link('stade', 'le-stade.html', 'Le stade')}
        {link('venir', 'venir-aux-tuffes.html', 'Venir aux Tuffes')}
        {link('apropos', 'a-propos.html', 'À propos')}
      </div>
      <div className="nav-right">
        <a className="btn-esf" href="https://www.esf-lesrousses.com/nordique/montagne-experiences/visite-stade-tuffes-raquettes/" target="_blank" rel="noopener">Visiter avec l'ESF</a>
        <window.ThemeToggle />
      </div>
    </nav>
  );
};

window.Footer = function () {
  return (
    <footer className="footer">
      <div className="footer-grid">
        <div className="footer-brand">
          <h4>Les Tuffes</h4>
          <p>Site indépendant qui rassemble le calendrier des compétitions et la veille presse pour le stade nordique de Prémanon. Sans lien avec le CNSNMM ou l'ENSM.</p>
        </div>
        <div className="footer-col"><h5>Navigation</h5><ul>
          <li><a href="./">Calendrier</a></li>
          <li><a href="articles.html">Actualités</a></li>
          <li><a href="le-stade.html">Le stade</a></li>
          <li><a href="venir-aux-tuffes.html">Venir aux Tuffes</a></li>
          <li><a href="a-propos.html">À propos</a></li>
        </ul></div>
        <div className="footer-col"><h5>Disciplines</h5><ul><li>Biathlon</li><li>Ski de fond</li><li>Combiné nordique</li><li>Saut à ski</li><li>Para-nordique</li></ul></div>
        <div className="footer-col"><h5>Contribuer</h5><ul>
          <li><a href="#annoncer" onClick={(e) => { e.preventDefault(); if (window.openSubmitEvent) window.openSubmitEvent(); else window.location.href = './#annoncer'; }}>Annoncer un événement</a></li>
          <li><a href="#contact" onClick={(e) => { e.preventDefault(); window.openContact('Signalement d\'erreur'); }}>Signaler une erreur</a></li>
          <li><a href="#contact" onClick={(e) => { e.preventDefault(); window.openContact('Devenir partenaire'); }}>Devenir partenaire</a></li>
          <li><a href="mentions-legales.html">Mentions légales</a></li>
        </ul></div>
      </div>
      <div className="footer-bottom">
        <span>© 2026 — Les Tuffes · Site indépendant</span>
        <span><a href="mentions-legales.html">Mentions légales · Confidentialité</a></span>
      </div>
    </footer>
  );
};
