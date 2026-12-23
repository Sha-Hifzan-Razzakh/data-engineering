/// <reference types="vite/client" />
interface ImportMetaEnv {
  readonly VITE_FIXTURES?: string;
  /** Repo the Assist pages link documents into (default: the upstream GitHub repo). */
  readonly VITE_REPO_URL?: string;
}
interface ImportMeta {
  readonly env: ImportMetaEnv;
}
