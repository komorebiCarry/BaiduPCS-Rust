import axios from 'axios'
import type { ApiResponse, FileEntry, ListDirectoryResponse, SortField, SortOrder } from './filesystem'

const WEB_AUTH_ACCESS_TOKEN_KEY = 'web_auth_access_token'

const apiClient = axios.create({
    baseURL: '/api/v1',
    timeout: 30000,
})

apiClient.interceptors.request.use(
    (config) => {
        const token = localStorage.getItem(WEB_AUTH_ACCESS_TOKEN_KEY)
        if (token) {
            config.headers.Authorization = `Bearer ${token}`
        }
        return config
    },
    (error) => Promise.reject(error)
)

export type { FileEntry, ListDirectoryResponse, SortField, SortOrder }

/** 本地文件列表：统计字段覆盖整个目录，不受分页影响 */
export interface LocalFileListData extends ListDirectoryResponse {
    /** 下载根目录，格式与 currentPath 一致 */
    rootPath: string
    folderCount: number
    fileCount: number
    /** 当前层文件总大小，不含子文件夹内容 */
    totalSize: number
}

class LocalFilesError extends Error {
    readonly code: number

    constructor(code: number, message: string) {
        super(message)
        this.code = code
    }
}

/** 目录不可用：不存在、不是目录或不在下载目录内 */
export function isLocalDirNotFoundError(error: unknown): boolean {
    return error instanceof LocalFilesError && error.code === 404
}

export interface DeleteLocalFilesData {
    deleted_count: number
    failed_paths: string[]
}

export async function listLocalFiles(
    /** 绝对路径，或相对下载目录的路径（`/` 分隔）；空表示下载目录 */
    path: string = '',
    page: number = 0,
    pageSize: number = 100,
    sortField: SortField = 'name',
    sortOrder: SortOrder = 'asc'
): Promise<LocalFileListData> {
    const response = await apiClient.get<ApiResponse<LocalFileListData>>('/local-files', {
        params: { path, page, page_size: pageSize, sort_field: sortField, sort_order: sortOrder }
    })

    if (response.data.code !== 0 || !response.data.data) {
        throw new LocalFilesError(response.data.code, response.data.message || '获取本地文件列表失败')
    }

    return response.data.data
}

export async function deleteLocalFiles(paths: string[]): Promise<DeleteLocalFilesData> {
    const response = await apiClient.post<ApiResponse<DeleteLocalFilesData>>('/local-files/delete', {
        paths
    })

    if (response.data.code !== 0 || !response.data.data) {
        throw new Error(response.data.message || '删除本地文件失败')
    }

    return response.data.data
}
