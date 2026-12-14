/* global React */
// Fenêtre commune à la fiche d'une épreuve, « Annoncer un événement » et
// « Nous écrire », plus les briques de formulaire qu'elles partagent.
//
// Fondée sur <dialog> + showModal() : c'est le navigateur qui retient le
// clavier dans la fenêtre, rend le reste de la page inerte et ferme sur Échap.
// Ce fichier ajoute ce que <dialog> ne fait pas seul : blocage du défilement
// derrière, clic à côté pour fermer, retour du clavier sur l'élément qui
// avait ouvert la fenêtre.
//
// Tout est enfermé dans une fonction : les scripts du site partagent la même
// portée globale, deux `const` de même nom feraient planter le second.
(function () {
  const { useRef, useLayoutEffect } = React;

  // onClose      : appelé sur Échap, clic à côté, bouton de fermeture.
  // labelledBy   : id du titre de la fenêtre.
  // backdropClose: false pour qu'un clic à côté ne ferme pas (saisie en cours).
  function STTDialog({ onClose, labelledBy, className, backdropClose = true, children }) {
    const ref = useRef(null);
    const closeRef = useRef(onClose);
    closeRef.current = onClose;
    const pressedOutside = useRef(false);

    useLayoutEffect(() => {
      const d = ref.current;
      const opener = document.activeElement;
      if (typeof d.showModal === 'function') d.showModal();
      else d.setAttribute('open', '');

      // Sur ordinateur, le curseur va dans le premier champ. Sur écran tactile,
      // sur la croix, pour ne pas ouvrir le clavier d'office. On choisit nous-mêmes :
      // quand le contenu défile, Chrome donnerait le focus à la fenêtre entière.
      const finePointer = window.matchMedia && window.matchMedia('(hover: hover) and (pointer: fine)').matches;
      const target = (finePointer && d.querySelector('[data-autofocus]')) || d.querySelector('.modal-close');
      if (target) target.focus();

      const onCancel = (e) => { e.preventDefault(); closeRef.current(); };
      // Chrome ferme quand même après deux Échap rapprochés : on suit.
      const onNativeClose = () => closeRef.current();
      d.addEventListener('cancel', onCancel);
      d.addEventListener('close', onNativeClose);

      const page = document.documentElement;
      const previousOverflow = page.style.overflow;
      page.style.overflow = 'hidden';

      return () => {
        d.removeEventListener('cancel', onCancel);
        d.removeEventListener('close', onNativeClose);
        page.style.overflow = previousOverflow;
        if (d.open && typeof d.close === 'function') d.close();
        if (opener && opener.isConnected && typeof opener.focus === 'function') opener.focus();
      };
    }, []);

    // Le <dialog> couvre tout l'écran : un clic dont la cible est le <dialog>
    // lui-même est un clic à côté de la fenêtre. On exige que l'appui ET le
    // relâchement soient à côté, sinon une sélection de texte qui déborde ferme tout.
    const onMouseDown = (e) => { pressedOutside.current = e.target === ref.current; };
    const onClick = (e) => {
      if (backdropClose && pressedOutside.current && e.target === ref.current) onClose();
      pressedOutside.current = false;
    };

    return (
      <dialog ref={ref} className="sheet" aria-labelledby={labelledBy} onMouseDown={onMouseDown} onClick={onClick}>
        <div className={'modal' + (className ? ' ' + className : '')}>{children}</div>
      </dialog>
    );
  }

  function STTCloseButton({ onClose, className }) {
    return (
      <button type="button" className={'modal-close' + (className ? ' ' + className : '')} onClick={onClose} aria-label="Fermer">
        <svg width="14" height="14" viewBox="0 0 14 14" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" aria-hidden="true">
          <path d="M1.5 1.5l11 11M12.5 1.5l-11 11" />
        </svg>
      </button>
    );
  }

  // Un champ : libellé relié, aide et message d'erreur annoncés avec le champ.
  // `children` reçoit les attributs à poser sur <input>, <select> ou <textarea>.
  function STTField({ id, label, required, hint, error, children }) {
    const describedBy = [hint && id + '-aide', error && id + '-erreur'].filter(Boolean).join(' ') || undefined;
    return (
      <div className={'fld' + (error ? ' has-error' : '')}>
        <label htmlFor={id}>
          {label}
          {required && <span className="req" aria-hidden="true"> *</span>}
        </label>
        {children({
          id,
          'aria-describedby': describedBy,
          'aria-invalid': error ? true : undefined,
          required: required || undefined,
        })}
        {hint && <span className="fld-hint" id={id + '-aide'}>{hint}</span>}
        {error && <span className="fld-msg" id={id + '-erreur'}>{error}</span>}
      </div>
    );
  }

  const RE_EMAIL = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;

  // Envoi avec délai maximal. Rejette avec une erreur dont `message` est déjà
  // une phrase pour le visiteur : ce qui s'est passé, et quoi faire.
  async function sttSend(url, options, timeoutMs = 20000) {
    if (navigator.onLine === false) {
      throw new Error('Pas de connexion à Internet. Votre saisie est conservée : vérifiez le réseau, puis renvoyez.');
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    let res;
    try {
      res = await fetch(url, { ...options, signal: controller.signal });
    } catch (err) {
      throw new Error(err && err.name === 'AbortError'
        ? 'L\'envoi prend trop de temps et a été interrompu. Votre saisie est conservée : réessayez dans un instant.'
        : 'L\'envoi n\'a pas pu partir (réseau coupé ou service injoignable). Votre saisie est conservée : réessayez dans un instant.');
    } finally {
      clearTimeout(timer);
    }
    if (res.status === 429) {
      throw new Error('Trop d\'envois en peu de temps. Votre saisie est conservée : réessayez dans quelques minutes.');
    }
    if (!res.ok) {
      throw new Error(`L'envoi n'a pas abouti (erreur ${res.status}). Votre saisie est conservée : réessayez dans un instant.`);
    }
    return res;
  }

  // Après un envoi refusé par la validation : curseur dans le premier champ en erreur.
  function sttFocusFirstError(errors, order, prefix) {
    const first = order.find(k => errors[k]);
    if (!first) return;
    const el = document.getElementById(prefix + first);
    if (el) el.focus();
  }

  Object.assign(window, { STTDialog, STTCloseButton, STTField, STT_RE_EMAIL: RE_EMAIL, sttSend, sttFocusFirstError });
})();
