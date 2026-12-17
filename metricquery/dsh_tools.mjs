// DSH native tools. Only the host owns the database connection and tool implementations.
import { randomUUID } from 'node:crypto'
import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as wait } from 'node:timers/promises'

export const name = 'platform-tools'
export const inject = ['tools']

export function apply(ctx) {
  const dir = process.env.MQ_TOOL_DIR
  for (const spec of JSON.parse(process.env.MQ_TOOL_SCHEMA)) {
    ctx.tools.register({
      ...spec,
      output: {
        schema: { type: 'string' },
        render: (_, text) => [{ type: 'text', text }],
      },
      async execute(args) {
        const path = join(dir, randomUUID())
        await writeFile(path + '.tmp', JSON.stringify({ name: spec.name, args }), { flag: 'wx' })
        await rename(path + '.tmp', path + '.call')
        for (let i = 0; i < 3000; i++) {
          try {
            return await readFile(path + '.result', 'utf8')
          } catch (error) {
            if (error.code !== 'ENOENT') throw error
          }
          await wait(25)
        }
        throw new Error('平台工具执行超时')
      },
    })
  }
}
