import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'

import { BackendCard } from './BackendCard'

function renderCard(fromYear: number | 'all' | null) {
  const onFromYearChange = vi.fn()
  render(
    <BackendCard
      backend="openalex"
      onBackendChange={vi.fn()}
      fromYear={fromYear}
      onFromYearChange={onFromYearChange}
    />,
  )
  return onFromYearChange
}

it('shows one fetch-range choice for each from_year shape', () => {
  renderCard(null)
  expect(screen.getByRole('radio', { name: /This year/ })).toBeChecked()
  expect(screen.queryByLabelText('First year of author fetches')).not.toBeInTheDocument()
})

it('writes null, a year or "all" into from_year', () => {
  const onFromYearChange = renderCard(2015)
  expect(screen.getByRole('radio', { name: /From a year/ })).toBeChecked()

  fireEvent.change(screen.getByLabelText('First year of author fetches'), { target: { value: '2010' } })
  expect(onFromYearChange).toHaveBeenLastCalledWith(2010)

  fireEvent.click(screen.getByRole('radio', { name: /All years/ }))
  expect(onFromYearChange).toHaveBeenLastCalledWith('all')

  fireEvent.click(screen.getByRole('radio', { name: /This year/ }))
  expect(onFromYearChange).toHaveBeenLastCalledWith(null)
})
