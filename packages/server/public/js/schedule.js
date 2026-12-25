// The schedule of an adapter: on or off, and how often.
import { CHOICES, checkChoice, DAYS, describeCron, parseCron, sameCron, toCron } from './cron.js'
import { h, newId, setText, setWhen, when } from './dom.js'
import { formFooter, labelled } from './fields.js'
import { exactTime } from './format.js'

/**
 * @param {object} options
 * @param {object} options.adapter details
 * @param {(schedule: {cron: string, enabled: boolean}) => Promise<object>} options.save returns the details
 * @param {string} options.zone the time zone of the server, if it is another than here
 */
export function scheduleForm({ adapter, save, zone }) {
  let current = adapter
  let shown // the interval before the last change
  let filled = '' // the cron line that was put there by the form, not by the user
  const controls = {
    enabled: h('input', { type: 'checkbox', id: newId('schedule') }),
    every: h('select', { id: newId('schedule') }, CHOICES.map(([value, label]) => h('option', { value }, label))),
    minute: h('input', { id: newId('schedule'), type: 'text', inputmode: 'numeric', class: 'short', autocomplete: 'off' }),
    day: h('select', { id: newId('schedule') }, [1, 2, 3, 4, 5, 6, 0].map((day) => h('option', { value: day }, DAYS[day]))),
    time: h('input', { id: newId('schedule'), type: 'time' }),
    cron: h('input', { id: newId('schedule'), type: 'text', class: 'mono', autocomplete: 'off', autocapitalize: 'none', spellcheck: 'false' }),
  }
  const parts = {
    enabled: labelled({ label: 'Run on a schedule', control: controls.enabled }),
    every: labelled({ label: 'How often', control: controls.every }),
    minute: labelled({ label: 'Minutes past the hour', control: controls.minute }),
    day: labelled({ label: 'Day', control: controls.day }),
    time: labelled({ label: 'Time', control: controls.time }),
    cron: labelled({ label: 'Cron line', control: controls.cron, help: 'Minute, hour, day of the month, month, day of the week.' }),
  }
  const next = when(null, { empty: '', focusable: true })
  const nextExact = h('span', { class: 'muted' })
  const nextLine = h('p', { class: 'next-run' }, 'Next run ', next, ' ', nextExact)
  const suggestion = h('button', {
    type: 'button', class: 'button quiet',
    onclick: () => {
      setChoice(parseCron(current.suggestedCron))
      form.dispatchEvent(new Event('input'))
      controls.every.focus()
    },
  })

  const choice = () => ({
    every: controls.every.value, minute: controls.minute.value, day: controls.day.value,
    time: controls.time.value, cron: controls.cron.value,
  })
  const setChoice = (values) => {
    for (const [name, value] of Object.entries(values)) controls[name].value = value
    shown = values.every
    filled = ''
  }
  const unsaved = () => controls.enabled.checked !== current.enabled || !sameCron(toCron(choice()), current.cron ?? toCron(parseCron(null)))
  const reset = () => {
    controls.enabled.checked = current.enabled
    setChoice(parseCron(current.cron))
    draw()
  }
  const draw = () => {
    const every = controls.every.value
    parts.minute.element.hidden = every !== 'hour'
    parts.day.element.hidden = every !== 'week'
    parts.time.element.hidden = every !== 'day' && every !== 'week'
    parts.cron.element.hidden = every !== 'cron'
    suggestion.hidden = !current.suggestedCron || sameCron(toCron(choice()), current.suggestedCron)
    setText(suggestion, `Use the suggested: ${describeCron(current.suggestedCron)}`)
    setWhen(next, current.nextRun)
    setText(nextExact, current.nextRun ? `(${exactTime(current.nextRun)}${zone && ', your time'})` : '')
    // the server only knows the next run of what is saved
    nextLine.hidden = !current.nextRun || unsaved()
  }

  const footer = formFooter({
    label: 'Save schedule', busyLabel: 'Saving…',
    undo: () => {
      reset()
      showErrors({})
      footer.show(false)
    },
  })
  const form = h('form', { class: 'form', novalidate: true },
    parts.enabled.element,
    h('div', { class: 'schedule' }, parts.every.element, parts.minute.element, parts.day.element, parts.time.element, parts.cron.element),
    suggestion,
    zone ? h('p', { class: 'help' }, `These times are in ${zone}, the time zone of the server.`) : '',
    nextLine,
    footer.element)

  form.addEventListener('input', () => {
    const { every } = choice()
    if (every !== shown && every === 'cron' && controls.cron.value === filled) {
      // start from what was chosen, so that there is something to change
      filled = toCron({ ...choice(), every: shown }) ?? ''
      controls.cron.value = filled
    }
    shown = every
    showErrors({})
    draw()
    footer.show(unsaved())
  })
  form.addEventListener('submit', (event) => {
    event.preventDefault()
    footer.submit(send)
  })

  async function send() {
    const errors = checkChoice(choice())
    showErrors(errors)
    if (Object.keys(errors).length) return
    const sent = { cron: toCron(choice()), enabled: controls.enabled.checked }
    let details
    try {
      details = await save(sent)
    } catch (error) {
      if (error.fields?.cron) showErrors({ [controls.every.value === 'cron' ? 'cron' : 'every']: error.fields.cron })
      throw error
    }
    current = details
    // keep what was changed while waiting for the answer
    if (sent.cron === toCron(choice()) && sent.enabled === controls.enabled.checked) reset()
    else draw()
    footer.done('Saved')
    footer.show(unsaved())
  }

  function showErrors(errors) {
    for (const [name, part] of Object.entries(parts)) part.setError(errors[name])
    const [first] = Object.keys(errors)
    if (first) controls[first].focus()
  }

  reset()
  return {
    element: form,
    unsaved,
    update(details) {
      const keep = unsaved() || form.contains(document.activeElement)
      current = details
      if (keep) draw()
      else reset()
    },
  }
}
