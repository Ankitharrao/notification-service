import { describe, expect, it } from 'vitest'
import { renderTemplate } from '../../src/utils/renderTemplate'

describe('renderTemplate', () => {
  it('substitutes every known placeholder', () => {
    expect(renderTemplate('Hi {{name}}, see {{link}}', { name: 'Asha', link: 'https://x.test' }))
      .toBe('Hi Asha, see https://x.test')
  })

  it('leaves unknown placeholders untouched so missing data is visible', () => {
    expect(renderTemplate('Hi {{name}}', {})).toBe('Hi {{name}}')
  })

  it('does not interpret replacement patterns in values', () => {
    expect(renderTemplate('{{a}}', { a: '$& $1' })).toBe('$& $1')
  })
})
