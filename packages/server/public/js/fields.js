// A form made from the settings that an adapter or a connection declares.
//
// The page refreshes itself while somebody may be typing. So a field takes a new value from the
// server only if the user hasn't changed it and isn't in it.
import { actionButton, h, newId, setAttribute, setText } from './dom.js'
import { linkParts } from './format.js'
import { defaultText, isChanged, optionsOf, readChanges, shownValue } from './values.js'

/** Label, control, help and error, tied together for screen readers. */
export function labelled({ label, needed, help, control, id = control.id }) {
  const helpId = help ? `${id}-help` : undefined
  const error = h('p', { class: 'field-error', id: `${id}-error` })
  const describe = (target, wrong) => {
    setAttribute(target, 'aria-describedby', [wrong && error.id, helpId].filter(Boolean).join(' ') || null)
    setAttribute(target, 'aria-invalid', wrong ? 'true' : null)
  }
  const title = h('label', { for: id }, label)
  const row = control.type === 'checkbox'
    ? h('div', { class: 'check' }, control, title)
    : h('div', { class: 'label' }, title, needed && h('span', { class: 'needed' }, 'required'))
  const element = h('div', { class: 'field' },
    row,
    help && h('p', { class: 'help', id: helpId }, help),
    control.type !== 'checkbox' && control,
    error)
  describe(control, false)
  return {
    element,
    setError(text = '', target = control) {
      setText(error, text)
      describe(target, Boolean(text))
    },
  }
}

const withLinks = (text) => linkParts(text).map((part) => (part.url
  ? h('a', { href: part.url, target: '_blank', rel: 'noreferrer' }, part.text) : part.text))

function helpOf(setting) {
  const byDefault = defaultText(setting)
  const parts = [
    setting.help && withLinks(setting.help),
    setting.type === 'path' && !setting.help && 'A path on the server.',
    byDefault && setting.type !== 'select' && `Empty means ${byDefault}.`,
  ].filter(Boolean)
  return parts.length ? parts.flatMap((part, i) => (i ? [' ', part] : [part])) : undefined
}

function createField(setting, options) {
  if (setting.secret) return secretField(setting, options)
  if (setting.type === 'boolean') return booleanField(setting)
  if (setting.type === 'select') return selectField(setting)
  return textField(setting)
}

const TEXT_INPUTS = {
  number: { type: 'text', inputmode: 'decimal', class: 'short' },
  url: { type: 'url' },
  path: { type: 'text', class: 'mono' },
}

// Nothing here is to be corrected, completed or remembered by the browser.
const RAW = { autocomplete: 'off', autocapitalize: 'none', spellcheck: 'false' }

function textControl(setting, id) {
  return setting.type === 'text'
    ? h('textarea', { id, rows: 4, spellcheck: 'false' })
    : h('input', { id, type: 'text', ...RAW, ...TEXT_INPUTS[setting.type] })
}

function textField(setting) {
  const control = textControl(setting, newId('setting'))
  const { element, setError } = labelled({ label: setting.label, needed: setting.required, help: helpOf(setting), control })
  return {
    element,
    setError,
    raw: () => control.value,
    set: (next) => { control.value = shownValue(next) },
    focus: () => control.focus(),
  }
}

function booleanField(setting) {
  const control = h('input', { id: newId('setting'), type: 'checkbox' })
  const { element, setError } = labelled({ label: setting.label, help: helpOf(setting), control })
  return {
    element,
    setError,
    raw: () => control.checked,
    set: (next) => { control.checked = shownValue(next) },
    focus: () => control.focus(),
  }
}

function selectField(setting) {
  const control = h('select', { id: newId('setting') })
  const { element, setError } = labelled({ label: setting.label, needed: setting.required, help: helpOf(setting), control })
  let options = []
  return {
    element,
    setError,
    raw: () => options[control.selectedIndex]?.value ?? '',
    set(next) {
      const value = shownValue(next)
      const byDefault = defaultText(next)
      options = optionsOf(next)
      if (!next.required || value === '') {
        options.unshift({ value: '', label: byDefault ? `Default (${byDefault})` : next.required ? 'Choose…' : 'Not set' })
      }
      if (!options.some((option) => option.value === value)) options.push({ value, label: `${value} (no longer offered)` })
      control.replaceChildren(...options.map(({ label }) => h('option', null, label)))
      control.selectedIndex = options.findIndex((option) => option.value === value)
    },
    focus: () => control.focus(),
  }
}

/**
 * A stored secret never comes back from the server, so it shows only that there is one. What is
 * typed stays readable: these are long keys to paste, and a wrong one is hard to find when hidden.
 */
function secretField(setting, { generate } = {}) {
  const id = newId('setting')
  const control = textControl(setting, id)
  control.classList.add('mono')
  const place = h('div', { class: 'secret' })
  const { element, setError } = labelled({ label: setting.label, needed: setting.required, help: helpOf(setting), control: place, id })
  setError('', control)
  let current = setting
  let mode = 'saved'

  const button = (label, onclick) => h('button', { type: 'button', class: 'button', 'aria-label': `${label} ${setting.label}`, onclick }, label)
  const go = (next, focus) => {
    mode = next
    if (mode !== 'typing') control.value = ''
    setError()
    draw()
    const target = focus === 'control' ? control : place.querySelector('button')
    target?.focus()
    element.dispatchEvent(new Event('input', { bubbles: true }))
  }
  const makeUp = () => {
    control.value = generate()
    control.focus()
    element.dispatchEvent(new Event('input', { bubbles: true }))
  }
  const draw = () => {
    // without a control, the buttons and "Saved" need a name for what they are about
    setAttribute(place, 'role', mode === 'typing' ? null : 'group')
    setAttribute(place, 'aria-label', mode === 'typing' ? null : setting.label)
    if (mode === 'saved') {
      place.replaceChildren(
        h('span', { class: 'secret-state' }, 'Saved'),
        button('Replace', () => go('typing', 'control')),
        button('Remove', () => go('removing')))
    } else if (mode === 'removing') {
      place.replaceChildren(
        h('span', { class: 'secret-state' }, 'Will be removed when you save'),
        button('Keep', () => go('saved')))
    } else {
      place.replaceChildren(...[
        control,
        generate && button('Generate', makeUp),
        current.set && button('Cancel', () => go('saved')),
      ].filter(Boolean))
    }
  }
  return {
    element,
    setError: (text) => setError(text, control),
    raw: () => (mode === 'removing' ? null : mode === 'typing' ? control.value : undefined),
    set(next) {
      current = next
      mode = next.set ? 'saved' : 'typing'
      control.value = ''
      draw()
    },
    focus: () => (mode === 'typing' ? control : place.querySelector('button')).focus(),
  }
}

/**
 * @param {object} options
 * @param {object[]} options.settings
 * @param {(values: object) => Promise<object[]>} options.save sends the changes and returns the
 *   settings as they are now
 * @param {string} [options.label] of the button
 * @param {Record<string, () => string>} [options.generate] by setting name: makes up a value
 */
export function settingsForm({ settings, save, label = 'Save settings', generate = {} }) {
  let current = settings
  const fields = new Map(settings.map((setting) => [setting.name, createField(setting, { generate: generate[setting.name] })]))
  for (const setting of settings) fields.get(setting.name).set(setting)

  const settingOf = (name) => current.find((setting) => setting.name === name)
  const isDirty = (name) => isChanged(settingOf(name), fields.get(name).raw())
  const unsaved = () => [...fields.keys()].some(isDirty)

  const footer = formFooter({ label, busyLabel: 'Saving…', undo })
  const form = h('form', { class: 'form', novalidate: true }, [...fields.values()].map((field) => field.element), footer.element)

  form.addEventListener('input', (event) => {
    for (const field of fields.values()) if (field.element.contains(event.target)) field.setError()
    footer.show(unsaved())
  })
  form.addEventListener('submit', (event) => {
    event.preventDefault()
    footer.submit(send)
  })

  async function send() {
    const entered = Object.fromEntries([...fields].map(([name, field]) => [name, field.raw()]))
    const { values, errors } = readChanges(current, entered)
    showErrors(errors)
    if (Object.keys(errors).length) return footer.fail('See the marked fields.')
    if (!Object.keys(values).length) {
      undo()
      return footer.done('Nothing to save')
    }
    let next
    try {
      next = await save(values)
    } catch (error) {
      showErrors(error.fields ?? {})
      throw error
    }
    // The answer may have taken a while. What was typed meanwhile stays, as a new change.
    update(next, (name) => fields.get(name).raw() !== entered[name])
    footer.done('Saved')
    footer.show(unsaved())
    form.dispatchEvent(new Event('saved'))
  }

  function showErrors(errors) {
    for (const [name, field] of fields) field.setError(errors[name])
    fields.get(Object.keys(errors).find((name) => fields.has(name)))?.focus()
  }

  function undo() {
    for (const [name, field] of fields) {
      field.set(settingOf(name))
      field.setError()
    }
    footer.show(false)
  }

  /** Takes new values from the server, except where the user is at work. */
  function update(next, keep = (name) => isDirty(name) || fields.get(name).element.contains(document.activeElement)) {
    const before = current
    const kept = new Set([...fields.keys()].filter(keep))
    current = settings.map(({ name }) => next.find((setting) => setting.name === name) ?? before.find((setting) => setting.name === name))
    for (const [name, field] of fields) {
      const same = JSON.stringify(settingOf(name)) === JSON.stringify(before.find((setting) => setting.name === name))
      if (!kept.has(name) && !(same && !isDirty(name))) field.set(settingOf(name))
    }
  }

  return { element: form, update, unsaved, raw: (name) => fields.get(name)?.raw() }
}

/**
 * The save button, what goes on, and what went wrong. With `undo` the button stands out only when
 * there is something to save.
 */
export function formFooter({ label, busyLabel, undo, primary = !undo }) {
  const note = h('span', { class: 'form-note', role: 'status' })
  const problem = h('p', { class: 'form-error', role: 'alert' })
  let work
  const button = actionButton({ label, busyLabel, class: primary ? 'primary' : '', type: 'submit' }, () => work())
  const undoButton = undo && h('button', { type: 'button', class: 'button quiet', hidden: true, onclick: () => { undo(); button.focus() } }, 'Undo changes')
  return {
    element: h('div', { class: 'form-footer' }, problem, h('div', { class: 'buttons' }, button, undoButton, note)),
    /** Runs what the button is for, and shows a failure. */
    async submit(task) {
      work = async () => {
        setText(problem, '')
        try {
          await task()
        } catch (error) {
          const isShown = Object.values(error.fields ?? {}).includes(error.message) // next to its field
          if (error.name !== 'AbortError' && !isShown) setText(problem, error.message)
        }
      }
      await button.run()
    },
    show(dirty) {
      if (undoButton) {
        undoButton.hidden = !dirty
        button.classList.toggle('primary', dirty)
      }
      if (dirty) setText(note, 'Not saved yet')
      else if (note.textContent === 'Not saved yet') setText(note, '')
      if (!dirty) setText(problem, '')
    },
    done(text) { setText(note, text) },
    fail(text) { setText(problem, text) },
  }
}
