// The sign-in. It covers the page instead of replacing it, so that a lost session doesn't lose
// what was typed there: the page waits behind it, with the request that found out.
import { get, post } from './api.js'
import { copyable, h, setText } from './dom.js'
import { formFooter, labelled } from './fields.js'

/**
 * @param {HTMLElement} root
 * @param {{lost: boolean, setupNeeded?: boolean}} options lost: there was a session a moment ago
 * @returns {Promise<{name: string}>} the user
 */
export function signIn(root, { lost, setupNeeded = false }) {
  return new Promise((resolve) => {
    const name = h('input', { id: 'signin-name', autocomplete: 'username', autocapitalize: 'none', spellcheck: 'false' })
    const password = h('input', { id: 'signin-password', type: 'password', autocomplete: 'current-password' })
    const fields = { name: labelled({ label: 'Name', control: name }), password: labelled({ label: 'Password', control: password }) }
    const footer = formFooter({ label: 'Sign in', busyLabel: 'Signing in…' })
    const setup = h('div', { class: 'setup' })
    const form = h('form', { class: 'form', novalidate: true }, fields.name.element, fields.password.element, footer.element)

    const showSetup = (needed) => {
      setup.hidden = !needed
      if (needed && !setup.firstChild) {
        setup.append(
          h('p', null, 'There is no account yet. Make one on the server with this command, with a name of your choice, and then sign in here.'),
          copyable('correl8 user <name>', 'the command'))
      }
    }
    const showErrors = (errors) => {
      fields.name.setError(errors.name)
      fields.password.setError(errors.password)
    }
    const send = async () => {
      const errors = {
        ...(!name.value.trim() && { name: 'This is needed' }),
        ...(!password.value && { password: 'This is needed' }),
      }
      showErrors(errors)
      if (errors.name) return name.focus()
      if (errors.password) return password.focus()
      try {
        const { user } = await post('/login', { name: name.value.trim(), password: password.value }, { session: false })
        root.replaceChildren()
        resolve(user)
      } catch (error) {
        password.select()
        password.focus()
        // the account may have been made, or not yet, since the page was opened
        get('/session', { session: false }).then((session) => showSetup(session.setupNeeded), () => {})
        throw error
      }
    }
    form.addEventListener('input', () => showErrors({}))
    form.addEventListener('submit', (event) => {
      event.preventDefault()
      footer.submit(send)
    })

    const reason = h('p', { role: 'status' })
    root.replaceChildren(h('div', { class: 'signin' }, h('h1', null, 'Correl8'), reason, setup, form))
    setText(reason, lost ? 'Your session has ended. Sign in to go on where you were.' : '')
    showSetup(setupNeeded)
    name.focus()
  })
}
