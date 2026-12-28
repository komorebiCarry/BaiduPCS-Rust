import { useRoute, useRouter } from 'vue-router'

/** 目录变化写入浏览器历史的方式：用户主动进入目录用 push，其余（初始化、回退、切账号、刷新）用 replace */
export type DirHistoryMode = 'push' | 'replace'

/**
 * 目录与地址栏 `?path=` 同步（网盘管理 / 本地文件共用）。根目录不带 query。
 *
 * 约定：目录加载成功后才写地址栏；地址栏变化时由页面对比当前目录决定是否加载。
 *
 * @param pagePath 所属页面路由；离开页面后在途请求返回时不再改地址栏
 * @param normalize 目录归一化；空串应得到该页面的根目录
 */
export function useDirQuery(pagePath: string, normalize: (dir: string) => string) {
  const route = useRoute()
  const router = useRouter()

  function queryText(key: string): string | null {
    const value = route.query[key]
    return typeof value === 'string' && value !== '' ? value : null
  }

  const isActive = () => route.path === pagePath
  const hasDir = () => queryText('path') !== null
  const dirInUrl = () => normalize(queryText('path') ?? '')
  /** 需要定位高亮的文件（仅网盘管理使用），写回地址栏时去掉 */
  const highlightInUrl = () => (hasDir() ? queryText('highlight') : null)

  function syncDir(dir: string, mode: DirHistoryMode) {
    if (!isActive()) return
    const target = normalize(dir)
    // 与原始 query 比较：非规范写法（多余斜杠等）也替换为规范路径
    const canonical = target === normalize('') ? null : target
    // 用原始值判断：空的 `?path=`、重复参数（数组）也要清理掉
    const raw = route.query.path
    const samePath = canonical === null ? raw === undefined : raw === canonical
    if (samePath && route.query.highlight === undefined) return
    const location = { path: pagePath, query: canonical === null ? {} : { path: canonical } }
    void (mode === 'push' && !samePath ? router.push(location) : router.replace(location))
  }

  return { route, isActive, hasDir, dirInUrl, highlightInUrl, syncDir }
}
