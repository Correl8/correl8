// The password, and signing out.
import { post } from '../api.js'
import { actionButton, h } from '../dom.js'
import { formFooter, labelled } from '../fields.js'
import { warnOf } from '../messages.js'

export async function account({ root, user, signal, setTitle, signOut }) {
  setTitle('Account')
  const control = (id, autocomplete) => h('input', { type: 'password', id, autocomplete })
  const controls = {
    current: control('password-current', 'current-password'),
    password: control('password-new', 'new-password'),
    again: control('password-again', 'new-password'),
  }
  const fields = {
    current: labelled({ label: 'Current password', control: controls.current }),
    password: labelled({ label: 'New password', control: controls.password }),
    again: labelled({ label: 'New password again', control: controls.again }),
  }
  const showErrors = (errors) => {
    for (const [name, field] of Object.entries(fields)) field.setError(errors[name])
    controls[Object.keys(errors).find((name) => name in controls)]?.focus()
  }
  const footer = formFooter({ label: 'Change password', busyLabel: 'Changing…' })
  const form = h('form', { class: 'form', novalidate: true },
    // tells a password manager whose password this is
    h('input', { type: 'text', class: 'hidden', autocomplete: 'username', value: user.name, readonly: true, tabindex: -1, 'aria-hidden': 'true' }),
    Object.values(fields).map((field) => field.element),
    footer.element)

  const change = async () => {
    const current = controls.current.value
    const password = controls.password.value
    const errors = {
      ...(!current && { current: 'This is needed' }),
      ...(!password && { password: 'This is needed' }),
      ...(password && password !== controls.again.value && { again: 'The two are not the same' }),
    }
    showErrors(errors)
    if (Object.keys(errors).length) return
    try {
      await post('/password', { current, password }, { signal })
    } catch (error) {
      showErrors(error.fields ?? {})
      throw error
    }
    form.reset()
    footer.done('Changed. All other sessions are signed out.')
  }
  form.addEventListener('input', () => {
    showErrors({})
    footer.done('')
  })
  form.addEventListener('submit', (event) => {
    event.preventDefault()
    footer.submit(change)
  })

  const leave = actionButton({ label: 'Sign out', busyLabel: 'Signing out…' }, async () => {
    try {
      await signOut()
    } catch (error) {
      warnOf(error)
    }
  })
  root.append(
    h('h1', { tabindex: -1 }, 'Account'),
    h('div', { class: 'narrow' },
      h('section', { class: 'panel', 'aria-labelledby': 'panel-session' },
        h('h2', { id: 'panel-session' }, 'This session'), h('p', null, `You are signed in as ${user.name}.`), leave),
      h('section', { class: 'panel', 'aria-labelledby': 'panel-password' }, h('h2', { id: 'panel-password' }, 'Password'), form)))
}
