/** Existing maintenance threads stay isolated from the owner’s shared provider sessions. */
export function isMaintenanceThread(thread: { readonly id: string }): boolean {
  return thread.id.startsWith("maintenance-work:");
}
