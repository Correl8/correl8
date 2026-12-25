# correl8

The framework of [Correl8](https://github.com/Correl8/correl8): collects data about your life into Elasticsearch.

An adapter tells where the data comes from and what a document looks like. The framework takes care of the
rest: what has been read already, retries, sign-ins, encrypted settings, dates, indices and errors.

```js
import { defineAdapter } from 'correl8'

export default defineAdapter({
  id: 'steps',
  title: 'Steps',
  settings: { key: { label: 'API key', secret: true, required: true } },
  indices: { steps: { steps: { count: 'long' } } },
  window: { size: '30d', overlap: '2d', start: '2020-01-01' },
  async import(ctx) {
    const days = await ctx.json(`https://steps.example/days?from=${ctx.from.toISOString()}&to=${ctx.to.toISOString()}`, {
      headers: { authorization: `Bearer ${ctx.settings.key}` },
    })
    await ctx.index('steps', days.map((day) => ({ id: day.date, start: day.date, original: day, data: { steps: { count: day.count } } })))
  },
})
```

Everything an adapter can do is in [docs/adapter-contract.md](../../docs/adapter-contract.md).
`correl8/testkit` runs an adapter in a test without a network or Elasticsearch.

Version 1 is not compatible with 0.9.
