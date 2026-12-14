/* global React, ReactDOM */
// Generic contact modal — opens via:
//   window.dispatchEvent(new CustomEvent('open-contact', { detail: { subject: '...' } }))
// or:
//   window.openContact('Mon sujet')
//
// Sends through FormSubmit (no email client required on the visitor's side).
// Mounted as its own React root, available on every page that loads contact.js.

const CONTACT_EMPTY = { name: '', email: '', message: '', honeypot: '' };
const CONTACT_ORDER = ['email', 'message'];

function validateContact(form) {
  const errors = {};
  if (!form.email.trim()) errors.email = 'Indiquez votre adresse e-mail pour recevoir la réponse.';
  else if (!window.STT_RE_EMAIL.test(form.email.trim())) errors.email = 'Cette adresse semble incomplète. Exemple : prenom@exemple.fr';
  if (!form.message.trim()) errors.message = 'Écrivez votre message.';
  return errors;
}

// La fenêtre, les champs et l'envoi viennent de dialog.jsx (chargé avant).
// NB : destructuration à l'intérieur du composant — app.js / articles.js
// déclarent déjà `useState` au niveau global, et deux `const` de même nom
// dans la portée globale font planter le second script chargé.
function ContactModal() {
  const { useState, useEffect, useRef } = React;
  const [open, setOpen] = useState(false);
  const [subject, setSubject] = useState('');
  const [form, setForm] = useState(CONTACT_EMPTY);
  const [errors, setErrors] = useState({});
  const [state, setState] = useState('idle'); // idle | sending | success | error
  const [sendError, setSendError] = useState('');
  const [sentTo, setSentTo] = useState('');
  const successRef = useRef(null);
  const stateRef = useRef(state);
  stateRef.current = state;

  useEffect(() => {
    const handler = (e) => {
      setSubject(e.detail?.subject || 'Contact');
      // Un message interrompu (fenêtre fermée par mégarde) est retrouvé à la
      // réouverture. On ne repart de zéro qu'après un envoi réussi.
      if (stateRef.current === 'success') {
        setForm(CONTACT_EMPTY);
        setErrors({});
        setState('idle');
        setSendError('');
      }
      setOpen(true);
    };
    window.addEventListener('open-contact', handler);
    return () => window.removeEventListener('open-contact', handler);
  }, []);

  useEffect(() => {
    if (state === 'success' && successRef.current) successRef.current.focus();
  }, [state]);

  const set = (k) => (e) => {
    const value = e.target.value;
    setForm(f => ({ ...f, [k]: value }));
    setErrors(errs => (errs[k] ? { ...errs, [k]: undefined } : errs));
  };
  const close = () => setOpen(false);
  const dirty = Object.keys(CONTACT_EMPTY).some(k => form[k] !== '');

  async function submit(e) {
    e.preventDefault();
    if (state === 'sending') return;
    if (form.honeypot) return;

    const found = validateContact(form);
    setErrors(found);
    if (Object.keys(found).length > 0) {
      window.sttFocusFirstError(found, CONTACT_ORDER, 'contact-');
      return;
    }
    setState('sending');
    setSendError('');

    const cfg = window.STT_CONFIG;
    try {
      await window.sttSend(`https://formsubmit.co/ajax/${cfg.FORMSUBMIT_EMAIL}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({
          _subject: `[Tuffes] ${subject} — ${form.name.trim() || form.email.trim()}`,
          _template: 'box',
          _replyto: form.email.trim(),
          Sujet: subject,
          Nom: form.name.trim() || '—',
          Email: form.email.trim(),
          Message: form.message.trim(),
        }),
      });
      setSentTo(form.email.trim());
      setState('success');
    } catch (err) {
      setState('error');
      setSendError(err.message);
    }
  }

  if (!open || !window.STTDialog) return null;

  const Field = window.STTField;

  return (
    <window.STTDialog onClose={close} labelledBy="contact-titre" className="submit-modal" backdropClose={!dirty || state === 'success'}>
      <window.STTCloseButton onClose={close} className="submit-close" />
      <div className="submit-body">
        {state === 'success' ? (
          <div className="submit-success" role="status">
            <div className="modal-eyebrow">Merci !</div>
            <h2 className="modal-title" id="contact-titre" tabIndex={-1} ref={successRef}>Message <em>envoyé</em></h2>
            <p style={{ fontFamily: 'var(--sans)', fontSize: 14.5, color: 'var(--text-2)', marginBottom: 24, fontWeight: 300, lineHeight: 1.6 }}>
              Votre message est bien parti. Vous recevrez une réponse à <strong>{sentTo}</strong> sous 48 h.
            </p>
            <button type="button" className="sponsor-cta" onClick={close} style={{ alignSelf: 'flex-start' }}>Fermer</button>
          </div>
        ) : (
          <form onSubmit={submit} noValidate>
            <div className="modal-eyebrow">{subject}</div>
            <h2 className="modal-title" id="contact-titre">Nous <em>écrire</em></h2>
            <p className="submit-intro">
              Message envoyé directement à l'équipe du site. Réponse à votre adresse e-mail.
              Les champs marqués <span className="req" aria-hidden="true">*</span><span className="sr-only">d'un astérisque</span> sont obligatoires.
            </p>

            <input type="text" tabIndex="-1" autoComplete="off" aria-hidden="true"
              value={form.honeypot} onChange={set('honeypot')}
              style={{ position: 'absolute', left: -9999, width: 1, height: 1, opacity: 0 }} />

            <Field id="contact-name" label="Votre nom">
              {(p) => <input {...p} type="text" data-autofocus autoComplete="name" value={form.name} onChange={set('name')} maxLength={120} placeholder="Optionnel" />}
            </Field>

            <Field id="contact-email" label="Votre e-mail" required error={errors.email} hint="Pour qu'on puisse vous répondre.">
              {(p) => <input {...p} type="email" autoComplete="email" value={form.email} onChange={set('email')} maxLength={254} placeholder="votre@email.fr" />}
            </Field>

            <Field id="contact-message" label="Message" required error={errors.message}>
              {(p) => <textarea {...p} rows="5" value={form.message} onChange={set('message')} maxLength={5000} placeholder="Votre message…" />}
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

// Expose the global trigger BEFORE mounting so early clicks can't TypeError.
window.openContact = (subj) => window.dispatchEvent(new CustomEvent('open-contact', { detail: { subject: subj } }));

// Mount on its own root so it works on every page that loads this script.
const contactRoot = document.createElement('div');
contactRoot.id = 'contact-root';
document.body.appendChild(contactRoot);
ReactDOM.createRoot(contactRoot).render(<ContactModal />);
