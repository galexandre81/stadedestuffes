/* global React, ReactDOM */
// Modal "Annoncer un événement" — public form, anyone can submit.
// Self-mounting (own React root) + event bus pattern, so it works
// from any page without prop drilling. Open via:
//   window.openSubmitEvent()
// or:
//   window.dispatchEvent(new CustomEvent('open-submit-event'))
//
// Insert into Supabase events with status='pending' (RLS enforces this),
// then sends a notification email via FormSubmit.
//
// La fenêtre, les champs et l'envoi viennent de dialog.jsx (chargé avant).

// Filet de sécurité : une page HTML restée en cache (dix minutes sur GitHub
// Pages) peut charger ce script sans la balise de dialog.js. On le charge alors
// ici ; les fenêtres ne s'ouvrent que sur une action, il sera arrivé avant.
if (!window.STTDialog) {
  const late = document.createElement('script');
  late.src = 'dialog.js';
  document.head.appendChild(late);
}

const SPORT_OPTIONS = ['Ski de fond', 'Biathlon', 'Combiné nordique', 'Saut à ski', 'Para', 'Autre / Plusieurs'];

const SUBMIT_EMPTY = {
  title: '', date_start: '', date_end: '', sport: '',
  public_access: '', has_catering: '', source_url: '', email: '', notes: '',
  honeypot: '',
};
// Ordre des champs à l'écran : sert à placer le curseur sur la première erreur.
const SUBMIT_ORDER = ['title', 'date_start', 'date_end', 'sport', 'source_url', 'email'];

function radioToBool(v) {
  if (v === 'true') return true;
  if (v === 'false') return false;
  return null;
}

// « stationdesrousses.com/… » devient « https://stationdesrousses.com/… ».
function normalizeUrl(value) {
  const v = value.trim();
  if (!v) return '';
  return /^https?:\/\//i.test(v) ? v : 'https://' + v;
}

function validateSubmit(form) {
  const errors = {};
  if (!form.title.trim()) errors.title = 'Indiquez le nom de l\'événement.';
  if (!form.date_start) errors.date_start = 'Indiquez la date de début.';
  if (form.date_start && form.date_end && form.date_end < form.date_start) {
    errors.date_end = 'La date de fin tombe avant la date de début. Corrigez l\'une des deux.';
  }
  if (!form.sport) errors.sport = 'Choisissez une discipline.';
  if (form.source_url.trim()) {
    let ok = false;
    try { ok = new URL(normalizeUrl(form.source_url)).hostname.includes('.'); } catch (e) { ok = false; }
    if (!ok) errors.source_url = 'Ce lien n\'est pas reconnu. Copiez l\'adresse complète de la page, par exemple https://www.ffs.fr/calendrier';
  }
  if (form.email.trim() && !window.STT_RE_EMAIL.test(form.email.trim())) {
    errors.email = 'Cette adresse semble incomplète. Exemple : prenom@exemple.fr';
  }
  return errors;
}

function SubmitEventModal() {
  const [open, setOpen] = React.useState(false);
  const [form, setForm] = React.useState(SUBMIT_EMPTY);
  const [errors, setErrors] = React.useState({});
  const [state, setState] = React.useState('idle'); // idle | sending | success | error
  const [sendError, setSendError] = React.useState('');
  const successRef = React.useRef(null);
  const stateRef = React.useRef(state);
  stateRef.current = state;

  React.useEffect(() => {
    const handler = () => {
      // Une saisie interrompue (fenêtre fermée par mégarde) est retrouvée à la
      // réouverture. On ne repart de zéro qu'après un envoi réussi.
      if (stateRef.current === 'success') {
        setForm(SUBMIT_EMPTY);
        setErrors({});
        setState('idle');
        setSendError('');
      }
      setOpen(true);
    };
    window.addEventListener('open-submit-event', handler);
    return () => window.removeEventListener('open-submit-event', handler);
  }, []);

  // Après l'envoi, le formulaire disparaît : on amène le clavier et le lecteur
  // d'écran sur le message de confirmation.
  React.useEffect(() => {
    if (state === 'success' && successRef.current) successRef.current.focus();
  }, [state]);

  if (!open || !window.STTDialog) return null;

  const close = () => setOpen(false);
  const set = (k) => (e) => {
    const value = e.target.value;
    setForm(f => ({ ...f, [k]: value }));
    setErrors(errs => (errs[k] ? { ...errs, [k]: undefined } : errs));
  };
  const dirty = Object.keys(SUBMIT_EMPTY).some(k => form[k] !== '');

  async function submit(e) {
    e.preventDefault();
    if (state === 'sending') return;
    if (form.honeypot) return;

    const found = validateSubmit(form);
    setErrors(found);
    if (Object.keys(found).length > 0) {
      window.sttFocusFirstError(found, SUBMIT_ORDER, 'annonce-');
      return;
    }
    setState('sending');
    setSendError('');

    const cfg = window.STT_CONFIG;
    const payload = {
      title:         form.title.trim().slice(0, 255),
      sport:         form.sport,
      date_start:    form.date_start,
      date_end:      form.date_end || null,
      public_access: radioToBool(form.public_access),
      has_catering:  radioToBool(form.has_catering),
      source_url:    normalizeUrl(form.source_url) || null,
      notes:         form.notes.trim() || null,
      source_name:   'Communauté',
      status:        'pending',
    };

    try {
      await window.sttSend(`${cfg.SUPABASE_URL}/rest/v1/events`, {
        method: 'POST',
        headers: {
          apikey: cfg.SUPABASE_ANON_KEY,
          Authorization: `Bearer ${cfg.SUPABASE_ANON_KEY}`,
          'Content-Type': 'application/json',
          Prefer: 'return=minimal',
        },
        body: JSON.stringify(payload),
      });

      // Notification email — best-effort, mais on log si ça échoue pour
      // pouvoir détecter une notif manquée. La soumission Supabase est OK
      // de toute façon, donc l'admin verra l'événement dans /admin.html.
      fetch(`https://formsubmit.co/ajax/${cfg.FORMSUBMIT_EMAIL}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({
          _subject: `🎿 Nouvel événement à valider — ${payload.title}`,
          _template: 'table',
          'Événement':     payload.title,
          'Discipline':    payload.sport,
          'Date début':    payload.date_start,
          'Date fin':      payload.date_end || '—',
          'Public':        payload.public_access === true ? 'Oui' : payload.public_access === false ? 'Non' : 'Inconnu',
          'Restauration':  payload.has_catering === true ? 'Oui' : payload.has_catering === false ? 'Non' : 'Inconnu',
          'Source':        payload.source_url || '—',
          'Notes':         payload.notes || '—',
          'Email contact': form.email.trim() || '—',
        }),
      })
        .then((r) => { if (!r.ok) console.warn('FormSubmit notif HTTP', r.status, '— check admin.html pour la soumission brute'); })
        .catch((err) => { console.warn('FormSubmit notif fetch failed:', err?.message, '— check admin.html pour la soumission brute'); });

      setState('success');
    } catch (err) {
      setState('error');
      setSendError(err.message);
    }
  }

  const Field = window.STTField;

  return (
    <window.STTDialog onClose={close} labelledBy="annonce-titre" className="submit-modal" backdropClose={!dirty || state === 'success'}>
      <window.STTCloseButton onClose={close} className="submit-close" />

      <div className="submit-body">
        {state === 'success' ? (
          <div className="submit-success" role="status">
            <div className="modal-eyebrow">Merci !</div>
            <h2 className="modal-title" id="annonce-titre" tabIndex={-1} ref={successRef}>Proposition <em>envoyée</em></h2>
            <p>Votre événement a été ajouté à la file de validation. Il sera examiné rapidement avant publication.</p>
            <button type="button" className="sponsor-cta" onClick={close} style={{ marginTop: 24, alignSelf: 'flex-start' }}>Fermer</button>
          </div>
        ) : (
          <form onSubmit={submit} noValidate>
            <div className="modal-eyebrow">Contribution communautaire</div>
            <h2 className="modal-title" id="annonce-titre">Annoncer un <em>événement</em></h2>
            <p className="submit-intro">
              Les informations seront examinées par un modérateur avant publication sur le calendrier public.
              Les champs marqués <span className="req" aria-hidden="true">*</span><span className="sr-only">d'un astérisque</span> sont obligatoires.
            </p>

            <input type="text" tabIndex="-1" autoComplete="off" aria-hidden="true"
              value={form.honeypot} onChange={set('honeypot')}
              style={{ position: 'absolute', left: -9999, width: 1, height: 1, opacity: 0 }} />

            <Field id="annonce-title" label="Nom de l'événement" required error={errors.title}>
              {(p) => <input {...p} type="text" data-autofocus value={form.title} onChange={set('title')} maxLength={255} placeholder="ex. Coupe de France FFS — Sprint" />}
            </Field>

            <div className="fld-row">
              <Field id="annonce-date_start" label="Date de début" required error={errors.date_start}>
                {(p) => <input {...p} type="date" value={form.date_start} onChange={set('date_start')} />}
              </Field>
              <Field id="annonce-date_end" label="Date de fin" error={errors.date_end}>
                {(p) => <input {...p} type="date" value={form.date_end} onChange={set('date_end')} min={form.date_start || undefined} />}
              </Field>
            </div>

            <Field id="annonce-sport" label="Discipline" required error={errors.sport}>
              {(p) => (
                <select {...p} value={form.sport} onChange={set('sport')}>
                  <option value="">— Sélectionner —</option>
                  {SPORT_OPTIONS.map(s => <option key={s} value={s}>{s}</option>)}
                </select>
              )}
            </Field>

            <div className="fld-row">
              <Field id="annonce-public_access" label="Ouverture au public">
                {(p) => (
                  <select {...p} value={form.public_access} onChange={set('public_access')}>
                    <option value="">— Inconnu —</option>
                    <option value="true">Oui, public admis</option>
                    <option value="false">Non, accès restreint</option>
                  </select>
                )}
              </Field>
              <Field id="annonce-has_catering" label="Restauration sur place">
                {(p) => (
                  <select {...p} value={form.has_catering} onChange={set('has_catering')}>
                    <option value="">— Inconnu —</option>
                    <option value="true">Oui</option>
                    <option value="false">Non</option>
                  </select>
                )}
              </Field>
            </div>

            <Field id="annonce-source_url" label="Lien web (source officielle)" error={errors.source_url}>
              {(p) => <input {...p} type="url" inputMode="url" autoComplete="url" value={form.source_url} onChange={set('source_url')} maxLength={500} placeholder="https://…" />}
            </Field>

            <Field id="annonce-email" label="Votre adresse e-mail" error={errors.email}
              hint="Pour qu'on vous recontacte si besoin. Ne sera jamais visible sur le site.">
              {(p) => <input {...p} type="email" autoComplete="email" value={form.email} onChange={set('email')} maxLength={254} placeholder="votre@email.fr" />}
            </Field>

            <Field id="annonce-notes" label="Autres informations">
              {(p) => <textarea {...p} rows="3" value={form.notes} onChange={set('notes')} maxLength={2000} placeholder="Horaires, inscriptions, remarques…" />}
            </Field>

            {sendError && <div className="fld-error" role="alert">{sendError}</div>}

            <div className="fld-actions">
              <button type="button" className="filter-btn" onClick={close}>Annuler</button>
              <button type="submit" className="sponsor-cta" aria-disabled={state === 'sending' || undefined}>
                {state === 'sending' ? 'Envoi…' : 'Envoyer →'}
              </button>
            </div>
          </form>
        )}
      </div>
    </window.STTDialog>
  );
}

// Expose the global trigger BEFORE mounting so any code that runs in the same
// tick (e.g. an early click handler) can call it without a TypeError.
window.openSubmitEvent = () => window.dispatchEvent(new CustomEvent('open-submit-event'));

// Mount on its own root so it works on every page that loads this script.
const submitRoot = document.createElement('div');
submitRoot.id = 'submit-event-root';
document.body.appendChild(submitRoot);
ReactDOM.createRoot(submitRoot).render(<SubmitEventModal />);
