import React, { createContext, useContext, useEffect, useRef, useState } from 'react'
import { api } from './api'
import { Icon } from './icons'

const ControlContext = createContext(null)

export function useControls() {
  return useContext(ControlContext)
}

export function ControlProvider({ children }) {
  const [token, setToken] = useState('')
  const [open, setOpen] = useState(false)
  const [input, setInput] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const inputRef = useRef(null)

  useEffect(() => {
    if (!open) return undefined
    inputRef.current?.focus()
    const closeOnEscape = event => { if (event.key === 'Escape') { setOpen(false); setInput(''); setError('') } }
    document.addEventListener('keydown', closeOnEscape)
    return () => document.removeEventListener('keydown', closeOnEscape)
  }, [open])

  const close = () => { setOpen(false); setInput(''); setError('') }
  const unlock = async event => {
    event.preventDefault()
    setBusy(true); setError('')
    try {
      await api('/control/access', { headers: { Authorization: `Bearer ${input}` } })
      setToken(input); close()
    } catch (err) { setError(err.message) }
    finally { setBusy(false) }
  }

  return <ControlContext.Provider value={{ token, unlock: () => setOpen(true), lock: () => setToken('') }}>
    {children}
    {open && <div className="modal-backdrop"><section className="modal" role="dialog" aria-modal="true" aria-labelledby="unlock-title"><div className="modal-icon"><Icon name="alert" size={20}/></div><h2 id="unlock-title">Unlock pipeline controls</h2><p>Enter the platform control token to run, pause, stop, or request deletion. It stays in this tab’s memory until you refresh or lock controls.</p><form onSubmit={unlock}><label className="field"><span>Control token</span><input ref={inputRef} type="password" autoComplete="off" required value={input} onChange={e => setInput(e.target.value)} placeholder="Enter your control token"/></label>{error && <div className="modal-error" role="alert">{error}</div>}<div className="modal-actions"><button type="button" className="button secondary" onClick={close}>Cancel</button><button type="submit" className="button primary" disabled={busy}>{busy ? 'Checking…' : 'Unlock controls'}</button></div></form></section></div>}
  </ControlContext.Provider>
}

export function ConfirmDialog({ title, message, confirmLabel, danger, busy, onClose, onConfirm }) {
  const cancelRef = useRef(null)
  useEffect(() => {
    cancelRef.current?.focus()
    const closeOnEscape = event => { if (event.key === 'Escape' && !busy) onClose() }
    document.addEventListener('keydown', closeOnEscape)
    return () => document.removeEventListener('keydown', closeOnEscape)
  }, [busy, onClose])
  return <div className="modal-backdrop"><section className="modal" role="dialog" aria-modal="true" aria-labelledby="confirm-title"><div className={`modal-icon ${danger ? 'danger' : ''}`}><Icon name="alert" size={20}/></div><h2 id="confirm-title">{title}</h2><p>{message}</p><div className="modal-actions"><button ref={cancelRef} type="button" className="button secondary" disabled={busy} onClick={onClose}>Cancel</button><button type="button" className={`button ${danger ? 'danger-button' : 'primary'}`} disabled={busy} onClick={onConfirm}>{busy ? 'Working…' : confirmLabel}</button></div></section></div>
}
