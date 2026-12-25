// Small helpers for the DOM. Text is always set as text: names and messages come from outside.
import { exactTime, relativeTime } from './format.js'

const PROPERTIES = new Set(['value', 'checked', 'open'])

/** h('a', { href: '#/', class: 'x', onclick }, 'Text', child, …). Empty children are left out. */
export function h(tag, props, ...children) {
  const element = document.createElement(tag)
  for (const [name, value] of Object.entries(props ?? {})) {
    if (value === undefined || value === null || value === false) continue
    if (name === 'class') element.className = value
    else if (name.startsWith('on')) element.addEventListener(name.slice(2), value)
    else if (PROPERTIES.has(name)) element[name] = value
    else element.setAttribute(name, value === true ? '' : value)
  }
  element.append(...children.flat(Infinity).filter((child) => child !== undefined && child !== null && child !== false))
  return element
}

/** Changes the text only if it is another: a live region would read it again. */
export function setText(element, text) {
  if (element.textContent !== text) element.textContent = text
}

export function setAttribute(element, name, value) {
  if (value === undefined || value === null || value === false) element.removeAttribute(name)
  else if (element.getAttribute(name) !== String(value)) element.setAttribute(name, value)
}

/** Puts the nodes into the parent in this order, and leaves alone what is in its place already. */
export function arrange(parent, nodes) {
  const wanted = new Set(nodes)
  for (const child of [...parent.children]) if (!wanted.has(child)) child.remove()
  let place = parent.firstElementChild
  for (const node of nodes) {
    if (node === place) place = place.nextElementSibling
    else parent.insertBefore(node, place)
  }
}

let ids = 0
export const newId = (prefix = 'id') => `${prefix}-${++ids}`

// Icons. The shapes differ, so that colour is never the only sign.

const SVG = 'http://www.w3.org/2000/svg'
const ICONS = {
  ok: ['M3.5 8.5l3 3 6-7'],
  failing: ['M8 1.8L14.8 14H1.2z', 'M8 6.2v3.6', 'M8 11.9v.1'],
  stale: ['M8 1.7a6.3 6.3 0 100 12.6A6.3 6.3 0 008 1.7z', 'M8 4.6V8l2.3 1.6'],
  paused: ['M5.5 4v8', 'M10.5 4v8'],
  unconfigured: ['M8 2v0', 'M12.2 3.8v0', 'M14 8v0', 'M12.2 12.2v0', 'M8 14v0', 'M3.8 12.2v0', 'M2 8v0', 'M3.8 3.8v0'],
  running: ['M8 2a6 6 0 106 6'],
  close: ['M4 4l8 8', 'M12 4l-8 8'],
}

export function icon(name) {
  const svg = document.createElementNS(SVG, 'svg')
  svg.setAttribute('viewBox', '0 0 16 16')
  svg.setAttribute('class', `icon icon-${name}`)
  svg.setAttribute('aria-hidden', 'true')
  for (const d of ICONS[name] ?? ICONS.unconfigured) {
    const path = document.createElementNS(SVG, 'path')
    path.setAttribute('d', d)
    svg.append(path)
  }
  return svg
}

/** Icon and word, such as "Failing". */
export function state({ label, icon: name }, tone = name) {
  return h('span', { class: `state tone-${tone}` }, icon(name), h('span', null, label))
}

// Times

/** "3 hours ago". The exact time shows on hover, and on focus if it can have it. */
export function when(date, { empty = 'Never', focusable = false } = {}) {
  const element = h('time', { class: 'when' })
  element.empty = empty
  element.focusable = focusable
  setWhen(element, date)
  return element
}

export function setWhen(element, date, empty = element.empty) {
  element.empty = empty
  setAttribute(element, 'datetime', date)
  setAttribute(element, 'tabindex', date && element.focusable ? 0 : null)
  element.classList.toggle('none', !date)
  setText(element, date ? relativeTime(date) : empty)
}

/** Keeps "3 min ago" true while the page is open. */
export function tickTimes() {
  for (const element of document.querySelectorAll('time.when[datetime]')) {
    setText(element, relativeTime(element.getAttribute('datetime')))
  }
}

/** One tooltip for all times, so that it can stay inside the window and close with Esc. */
export function startTooltips(tooltip) {
  let owner
  const show = (event) => {
    const target = event.target.closest?.('time.when[datetime]')
    if (!target || target === owner) return
    hide()
    owner = target
    setText(tooltip, exactTime(target.getAttribute('datetime')))
    target.setAttribute('aria-describedby', tooltip.id)
    tooltip.hidden = false
    const place = target.getBoundingClientRect()
    const size = tooltip.getBoundingClientRect()
    const left = Math.min(place.left, document.documentElement.clientWidth - size.width - 8)
    const below = place.bottom + 6 + size.height < window.innerHeight
    tooltip.style.left = `${Math.max(8, left)}px`
    tooltip.style.top = `${below ? place.bottom + 6 : place.top - size.height - 6}px`
  }
  const hide = () => {
    owner?.removeAttribute('aria-describedby')
    owner = undefined
    tooltip.hidden = true
  }
  const leave = (event) => {
    // the pointer may go on to the tooltip, to read or copy it
    if (!tooltip.contains(event.relatedTarget) && !owner?.contains(event.relatedTarget)) hide()
  }
  document.addEventListener('pointerover', show)
  document.addEventListener('pointerout', leave)
  document.addEventListener('focusin', show)
  document.addEventListener('focusout', leave)
  document.addEventListener('scroll', hide, { passive: true, capture: true })
  document.addEventListener('keydown', (event) => { if (event.key === 'Escape') hide() })
}

// Buttons

/**
 * A button that waits for its work. It isn't disabled while it does, because that would take the
 * focus away; it only ignores further clicks.
 */
export function actionButton({ label, busyLabel = label, class: className = '', type = 'button' }, work) {
  const button = h('button', { type, class: `button ${className}`.trim() }, label)
  button.run = async (...args) => {
    if (button.getAttribute('aria-disabled') === 'true') return
    button.setAttribute('aria-disabled', 'true')
    const before = button.textContent
    setText(button, busyLabel)
    try {
      await work(...args)
    } finally {
      button.removeAttribute('aria-disabled')
      if (button.textContent === busyLabel) setText(button, before)
    }
  }
  if (type === 'button') button.addEventListener('click', () => button.run())
  return button
}

/** A text to copy, such as an address, with its button. */
export function copyable(text, label) {
  const code = h('code', { class: 'copy-text', tabindex: 0 }, text)
  const note = h('span', { class: 'copy-note', role: 'status' })
  const button = h('button', {
    type: 'button', class: 'button', 'aria-label': `Copy ${label}`,
    onclick: async () => {
      setText(note, '')
      setText(note, await copy(code) ? 'Copied' : 'Selected. Copy it with the keyboard.')
    },
  }, 'Copy')
  const element = h('div', { class: 'copy' }, code, button, note)
  element.set = (value) => setText(code, value)
  return element
}

async function copy(element) {
  try {
    await navigator.clipboard.writeText(element.textContent)
    return true
  } catch {
    // The clipboard needs https. Without it, leave the text selected for the user.
    getSelection().selectAllChildren(element)
    return document.execCommand('copy')
  }
}
