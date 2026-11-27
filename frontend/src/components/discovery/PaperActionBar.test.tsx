import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import { PaperActionBar } from './PaperActionBar'

const noop = () => {}
const dividers = (c: HTMLElement) => c.querySelectorAll('div[aria-hidden].w-px').length

describe('PaperActionBar dividers', () => {
  it('groups actions with dividers when labels show', () => {
    const { container } = render(
      <PaperActionBar onDismiss={noop} onQueue={noop} onAdd={noop} onLike={noop} onLove={noop} onDislike={noop} />,
    )
    expect(dividers(container)).toBe(2)
  })

  it('drops them on an icon-only tile bar so six actions fit on one row', () => {
    const { container } = render(
      <PaperActionBar
        compact
        showLabels={false}
        onDismiss={noop}
        onQueue={noop}
        onAdd={noop}
        onLike={noop}
        onLove={noop}
        onDislike={noop}
      />,
    )
    expect(dividers(container)).toBe(0)
  })
})
