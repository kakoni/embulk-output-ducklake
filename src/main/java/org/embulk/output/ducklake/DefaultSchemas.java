package org.embulk.output.ducklake;

final class DefaultSchemas {
    private DefaultSchemas() {}

    static String defaultFor(String catalogType) {
        if (catalogType == null) {
            return "public";
        }
        switch (catalogType.toLowerCase()) {
            case "postgres":
                return "public";
            case "sqlite":
            case "duckdb":
                return "main";
            case "mysql":
                // MySQL "schema" maps to database; default is configured in the URL.
                // Use "public" as a benign default; adjust as needed for your environment.
                return "public";
            default:
                return "public";
        }
    }
}

