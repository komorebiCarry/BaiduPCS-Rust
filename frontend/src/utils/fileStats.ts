/** 一组文件条目的统计；size 只含文件，不含文件夹内容 */
export interface FileStats {
  total: number
  folders: number
  files: number
  size: number
}

export function summarizeFiles<T>(
    items: readonly T[],
    isFolder: (item: T) => boolean,
    sizeOf: (item: T) => number | null,
): FileStats {
  let folders = 0
  let size = 0
  for (const item of items) {
    if (isFolder(item)) folders++
    else size += sizeOf(item) ?? 0
  }
  return { total: items.length, folders, files: items.length - folders, size }
}
