import React, { useEffect, useId, useRef } from 'react'
import { Icon } from './icons'

export function ConfirmDialog({ title, message, detail, confirmLabel, danger, busy, onClose, onConfirm }) {
  const dialogRef = useRef(null)
  const cancelRef = useRef(null)
  const titleId = useId()
  const descriptionId = useId()

  useEffect(() => {
    const previousFocus = document.activeElement
    cancelRef.current?.focus()
    return () => { if (previousFocus?.isConnected) previousFocus.focus() }
  }, [])

  useEffect(() => {
    const handleKeyDown = event => {
      if (event.key === 'Escape' && !busy) { event.preventDefault(); onClose() }
      if (event.key !== 'Tab') return
      const buttons = [...dialogRef.current.querySelectorAll('button:not(:disabled)')]
      if (!buttons.length) { event.preventDefault(); return }
      const first = buttons[0]
      const last = buttons[buttons.length - 1]
      if (event.shiftKey && (document.activeElement === first || !dialogRef.current.contains(document.activeElement))) {
        event.preventDefault(); last.focus()
      } else if (!event.shiftKey && (document.activeElement === last || !dialogRef.current.contains(document.activeElement))) {
        event.preventDefault(); first.focus()
      }
    }
    document.addEventListener('keydown', handleKeyDown)
    return () => document.removeEventListener('keydown', handleKeyDown)
  }, [busy, onClose])

  return <div className="modal-backdrop">
    <section ref={dialogRef} className="modal" role="dialog" aria-modal="true" aria-labelledby={titleId} aria-describedby={descriptionId}>
      <div className="modal-heading">
        <div className={`modal-icon ${danger ? 'danger' : ''}`}><Icon name={danger ? 'alert' : 'flow'} size={22}/></div>
        <div className="modal-heading-text"><span className="modal-eyebrow">Confirm action</span><h2 id={titleId}>{title}</h2></div>
        <button type="button" className="modal-close" aria-label="Close dialog" disabled={busy} onClick={onClose}><span aria-hidden="true">×</span></button>
      </div>
      <div className="modal-body" id={descriptionId}>
        <p>{message}</p>
        {detail && <div className={`modal-detail ${danger ? 'danger' : ''}`}><Icon name="alert" size={17}/><span>{detail}</span></div>}
      </div>
      <div className="modal-actions"><button ref={cancelRef} type="button" className="button secondary" disabled={busy} onClick={onClose}>Cancel</button><button type="button" className={`button ${danger ? 'danger-button' : 'primary'}`} disabled={busy} onClick={onConfirm}>{busy ? 'Working…' : confirmLabel}</button></div>
    </section>
  </div>
}
