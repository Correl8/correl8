// Messages at the bottom of the window, and questions.
import { h, icon } from './dom.js'

const SHOWN_FOR = 7000

/** Good news goes away by itself. */
export function tell(text) {
  const message = add('news', text)
  let timer
  const stop = () => clearTimeout(timer)
  const start = () => {
    stop()
    timer = setTimeout(() => message.remove(), SHOWN_FOR)
  }
  message.addEventListener('pointerenter', stop)
  message.addEventListener('pointerleave', start)
  message.addEventListener('focusin', stop)
  message.addEventListener('focusout', start)
  start()
}

/** Bad news stays until somebody closes it. The same twice shows once. */
export function warn(text) {
  for (const message of document.getElementById('alerts').children) {
    if (message.firstElementChild.textContent === text) message.remove()
  }
  add('alerts', text)
}

/** For a failed action. Nothing to say if the user has left the page meanwhile. */
export function warnOf(error) {
  if (error.name !== 'AbortError') warn(error.message)
}

export function clearMessages() {
  document.getElementById('news').replaceChildren()
  document.getElementById('alerts').replaceChildren()
}

function add(place, text) {
  const message = h('div', { class: 'message' },
    h('p', null, text),
    h('button', { type: 'button', class: 'icon-button', 'aria-label': 'Close the message', onclick: () => message.remove() }, icon('close')))
  document.getElementById(place).append(message)
  return message
}

/**
 * Asks before something that can't simply be undone.
 * @param {{title: string, text: string, yes: string, no?: string, danger?: boolean}} question danger:
 *   something gets lost
 * @returns {Promise<boolean>}
 */
export function ask({ title, text, yes, no = 'Cancel', danger = true }) {
  return new Promise((resolve) => {
    const dialog = h('dialog', { class: 'dialog', 'aria-labelledby': 'dialog-title', 'aria-describedby': 'dialog-text' },
      h('form', { method: 'dialog' },
        h('h2', { id: 'dialog-title' }, title),
        h('p', { id: 'dialog-text' }, text),
        h('div', { class: 'buttons' },
          h('button', { class: 'button', value: 'no', autofocus: true }, no),
          h('button', { class: `button ${danger ? 'danger' : 'primary'}`, value: 'yes' }, yes))))
    dialog.addEventListener('close', () => {
      dialog.remove()
      resolve(dialog.returnValue === 'yes')
    })
    document.body.append(dialog)
    dialog.showModal()
  })
}
