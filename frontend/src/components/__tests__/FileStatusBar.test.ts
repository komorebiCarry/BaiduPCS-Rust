import { mount } from '@vue/test-utils'
import { describe, expect, it } from 'vitest'
import FileStatusBar from '../FileStatusBar.vue'
import { summarizeFiles } from '@/utils/fileStats'

const GB = 1024 ** 3
const stats = { total: 128, folders: 5, files: 123, size: 3 * GB }
const text = (props: Record<string, unknown>) =>
  mount(FileStatusBar, { props: { stats, complete: true, ...props } }).text()

describe('FileStatusBar', () => {
  it('加载完标注「共」，未加载完标注「已加载」', () => {
    expect(text({})).toBe('共 128 项：文件夹 5 个，文件 123 个，共 3.00 GB')
    expect(text({ complete: false })).toMatch(/^已加载 128 项：/)
  })

  it('移动端精简；搜索态只显示结果数', () => {
    expect(text({ compact: true })).toBe('共 128 项 · 3.00 GB')
    expect(text({ searchMode: true, complete: false })).toBe('已加载 128 条结果')
  })

  it('已选统计：含文件夹时注明不含其大小，未选不显示', () => {
    const selected = (folders: number, files: number) =>
      text({ selected: { total: folders + files, folders, files, size: files * GB } })
    expect(selected(0, 0)).not.toContain('已选')
    expect(selected(0, 2)).toContain('已选 2 个文件，共 2.00 GB')
    expect(selected(2, 0)).toContain('已选 2 个文件夹')
    expect(selected(1, 2)).toContain('已选 3 项：文件夹 1 个，文件 2 个，共 2.00 GB（不含文件夹大小）')
  })

  it('summarizeFiles 不计入文件夹大小', () => {
    const items = [{ d: true, s: 999 }, { d: false, s: 10 }, { d: false, s: null }]
    expect(summarizeFiles(items, (i) => i.d, (i) => i.s)).toEqual({ total: 3, folders: 1, files: 2, size: 10 })
  })
})
