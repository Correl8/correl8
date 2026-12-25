// Stands in for the command line: the name of the adapter says what to do.
const args = process.argv.slice(2)
const id = args[1]

if (id === 'stubborn') process.on('SIGTERM', () => console.log('No'))
console.log(args.join(' '))
if (id === 'fails') {
  console.error('It went wrong')
  process.exitCode = 1
}
if (id === 'busy') process.exitCode = 75
if (id === 'crashes') process.kill(process.pid, 'SIGKILL')
if (['slow', 'stubborn', 'patient'].includes(id)) setInterval(() => {}, 1000)
