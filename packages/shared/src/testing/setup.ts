import { initializeGT } from "gt-i18n";

// Agent sessions inherit the host database, which would scope guidance to real threads.
delete process.env.SESZAT_PERSONAL_THREADS_DB;

await initializeGT({ defaultLocale: "en" });
