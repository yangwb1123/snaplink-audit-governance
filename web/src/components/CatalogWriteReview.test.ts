// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import Harness from './CatalogWriteReview.testHarness.svelte'

let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined
function button(label: string) {
  const node = [...target.querySelectorAll('button')].find((button) => button.textContent?.trim() === label)
  if (!node) throw new Error(`Missing button: ${label}`)
  return node
}
beforeEach(() => { target = document.createElement('div'); document.body.append(target) })
afterEach(async () => { if (component) await unmount(component); component = undefined; target.remove() })

describe('CatalogWriteReview fixed accessible configuration-only UI', () => {
  it.each([['source', '来源变更结果核对'], ['schema', 'Schema 变更结果核对']] as const)('labels the %s region with exact target and no execution claim', async (kind, label) => {
    component = mount(Harness, { target, props: { kind } }); await tick()
    const region = target.querySelector(`[role="region"][aria-label="${label}"]`)
    expect(region).not.toBeNull()
    expect(region?.querySelector('h4')?.textContent).toContain('提交结果未知')
    expect(region?.textContent).toContain('tenant-a'); expect(region?.textContent).toContain('exact-target v7')
    expect(region?.textContent).toContain('当前观察不是本次提交的执行证明；未发现不证明未执行；不要盲目重发')
    expect(region?.querySelector('[role="status"]')).toBeNull()
    expect(region?.textContent).not.toContain('重新编辑（不重发）')
  })
  it('only calls explicit actions, disables repeat read and cancels without unlocking', async () => {
    component = mount(Harness, { target }); await tick()
    expect(target.querySelector('output')?.textContent).toBe('reads:0 cancels:0 edits:0')
    button('只读核对').click(); await tick()
    const read = button('正在只读核对')
    expect(read.disabled).toBe(true)
    read.disabled = false; read.dispatchEvent(new MouseEvent('click', { bubbles: true })); await tick()
    expect(target.querySelector('output')?.textContent).toBe('reads:1 cancels:0 edits:0')
    button('取消核对').click(); await tick()
    expect(button('只读核对').disabled).toBe(false)
    expect(target.querySelector('output')?.textContent).toBe('reads:1 cancels:1 edits:0')
    expect(target.textContent).not.toContain('重新编辑（不重发）')
  })
  it.each([['匹配夹具', '当前配置一致'], ['不同夹具', '当前配置不同'], ['缺失夹具', '当前未发现目标'], ['失败夹具', '无法核对当前配置']])('renders the fixed %s result and only valid observations offer edit', async (fixture, result) => {
    component = mount(Harness, { target }); await tick()
    button(fixture).click(); await tick()
    expect(target.querySelector('[role="status"]')?.textContent).toBe(result)
    if (fixture === '失败夹具') expect(target.textContent).not.toContain('重新编辑（不重发）')
    else {
      button('重新编辑（不重发）').click(); await tick()
      expect(target.querySelector('output')?.textContent).toBe('reads:0 cancels:0 edits:1')
      button('只读核对').click(); await tick()
      expect(target.textContent).not.toContain('重新编辑（不重发）')
    }
  })
  it('guards synthesized events after permission withdrawal', async () => {
    component = mount(Harness, { target }); await tick()
    button('匹配夹具').click(); button('撤回权限夹具').click(); await tick()
    for (const label of ['只读核对', '重新编辑（不重发）']) {
      const action = button(label); expect(action.disabled).toBe(true)
      action.disabled = false; action.dispatchEvent(new MouseEvent('click', { bubbles: true }))
    }
    await tick()
    expect(target.querySelector('output')?.textContent).toBe('reads:0 cancels:0 edits:0')
  })
})
