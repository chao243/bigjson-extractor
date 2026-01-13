import { parser } from "stream-json";
import { streamObject } from "stream-json/streamers/StreamObject";
import { chain } from "stream-chain";
import crypto from "crypto";
import { mkdir, rename } from "node:fs/promises";
import { existsSync } from "node:fs";

interface ExtractOptions {
  inputFile: string;
  outputDir?: string;
  concurrency?: number;
  shardDepth?: number; // 0 = no sharding, 1 = 2 chars, 2 = 4 chars
  sanitize?: boolean;
  verbose?: boolean;
}

/**
 * Safely convert a key to a valid filename
 */
function sanitizeKey(key: string): string {
  return key.replace(/[^a-zA-Z0-9_\-.]/g, "_");
}

/**
 * Generate a safe filename from a key
 */
function getSafeFilename(key: string, options: ExtractOptions): string {
  const sanitized = options.sanitize !== false ? sanitizeKey(key) : key;

  const maxLen = 200;
  const safeName = sanitized.length > maxLen ? sanitized.slice(0, maxLen) : sanitized;

  return `${safeName}.json`;
}

/**
 * Get shard path for a key to avoid directory bloat
 */
function getShardPath(key: string, shardDepth: number): string {
  if (shardDepth === 0) return "";

  const hash = crypto.createHash("sha256").update(key).digest("hex");

  let path = "";
  for (let i = 0; i < shardDepth; i++) {
    path += `${hash.slice(i * 2, i * 2 + 2)}/`;
  }

  return path;
}

/**
 * Atomically write a file
 */
async function atomicWrite(filepath: string, content: string): Promise<void> {
  const tmpPath = `${filepath}.tmp.${Date.now()}.${process.pid}`;

  try {
    await Bun.write(tmpPath, content);
    await rename(tmpPath, filepath);
  } catch (error) {
    if (existsSync(tmpPath)) {
      await Bun.file(tmpPath).delete();
    }
    throw error;
  }
}

/**
 * Extract key-value pairs from large JSON file
 */
export async function extractJson(options: ExtractOptions): Promise<void> {
  const {
    inputFile,
    outputDir = "output",
    concurrency = 8,
    shardDepth = 2,
    sanitize = true,
    verbose = false,
  } = options;

  await mkdir(outputDir, { recursive: true });

  let totalKeys = 0;
  let successCount = 0;
  let errorCount = 0;
  const errors: Array<{ key: string; error: string }> = [];

  const semaphore: Array<() => void> = [];
  const maxConcurrency = concurrency;

  function acquire(): Promise<() => void> {
    if (semaphore.length < maxConcurrency) {
      const release = () => {
        const next = semaphore.shift();
        if (next) next();
      };
      return Promise.resolve(release);
    }

    return new Promise((resolve) => {
      semaphore.push(() => resolve(acquire()));
    });
  }

  const pipeline = chain([
    Bun.file(inputFile).stream(),
    parser(),
    streamObject(),
  ]);

  console.log(`Starting extraction from: ${inputFile}`);
  console.log(`Output directory: ${outputDir}`);
  console.log(`Concurrency: ${concurrency}`);
  console.log(`Shard depth: ${shardDepth} (${shardDepth === 0 ? "no sharding" : `${Math.pow(16, shardDepth)} directories`})`);
  console.log("");

  const startTime = Date.now();

  let pendingOps = 0;
  const onOpComplete = () => {
    pendingOps--;
    if (pendingOps === 0 && pipelineEnded) {
      printSummary();
    }
  };

  let pipelineEnded = false;

  function printSummary() {
    const duration = ((Date.now() - startTime) / 1000).toFixed(2);
    const rate = (totalKeys / parseFloat(duration)).toFixed(2);

    console.log(`\n\nExtraction completed!`);
    console.log(`Total keys: ${totalKeys}`);
    console.log(`Successfully extracted: ${successCount}`);
    console.log(`Errors: ${errorCount}`);
    console.log(`Duration: ${duration}s`);
    console.log(`Rate: ${rate} keys/s`);

    if (errors.length > 0) {
      console.log(`\nFirst 10 errors:`);
      errors.slice(0, 10).forEach(({ key, error }) => {
        console.log(`  - ${key}: ${error}`);
      });

      if (errors.length > 10) {
        console.log(`  ... and ${errors.length - 10} more errors`);
      }
    }
  }

  pipeline.on("data", async (data) => {
    totalKeys++;

    const key = data.key;
    const value = data.value;

    if (typeof key !== "string") {
      if (verbose) console.warn(`Skipping non-string key: ${key}`);
      return;
    }

    pendingOps++;
    const release = await acquire();

    try {
      const safeFilename = getSafeFilename(key, { sanitize });
      const shardPath = getShardPath(key, shardDepth);
      const outputPath = `${outputDir}/${shardPath}${safeFilename}`;

      if (shardPath) {
        await mkdir(`${outputDir}/${shardPath}`, { recursive: true });
      }

      const jsonContent = JSON.stringify(value, null, 2);
      await atomicWrite(outputPath, jsonContent);

      successCount++;

      if (verbose) {
        console.log(`[${successCount}] ${key} -> ${outputPath}`);
      } else if (totalKeys % 100 === 0) {
        process.stdout.write(`\rExtracted: ${totalKeys} keys (success: ${successCount}, errors: ${errorCount})`);
      }
    } catch (error) {
      errorCount++;
      const errorMsg = error instanceof Error ? error.message : String(error);
      errors.push({ key, error: errorMsg });
      if (verbose) console.error(`Error extracting key "${key}": ${errorMsg}`);
    } finally {
      release();
      onOpComplete();
    }
  });

  pipeline.on("end", () => {
    pipelineEnded = true;
    if (pendingOps === 0) {
      printSummary();
    }
  });

  pipeline.on("error", (error) => {
    console.error(`Pipeline error:`, error);
    process.exit(1);
  });
}

// CLI interface
if (import.meta.main) {
  const args = process.argv.slice(2);

  if (args.length === 0 || args.includes("--help") || args.includes("-h")) {
    console.log(`
Usage: bun run extract.ts <input-file> [options]

Options:
  --output, -o <dir>      Output directory (default: output)
  --concurrency, -c <num>  Max concurrent writes (default: 8)
  --shard-depth, -s <num>  Shard depth: 0=none, 1=2 chars, 2=4 chars (default: 2)
  --no-sanitize            Don't sanitize keys in filenames
  --verbose, -v            Show detailed progress

Examples:
  bun run extract.ts large-file.json
  bun run extract.ts large-file.json --output data --concurrency 16
  bun run extract.ts large-file.json -c 32 -s 1 -v
    `);
    process.exit(0);
  }

  const inputFile = args[0];
  const options: ExtractOptions = { inputFile };

  // Parse options
  for (let i = 1; i < args.length; i++) {
    const arg = args[i];

    if (arg === "--output" || arg === "-o") {
      options.outputDir = args[++i];
    } else if (arg === "--concurrency" || arg === "-c") {
      options.concurrency = parseInt(args[++i], 10);
    } else if (arg === "--shard-depth" || arg === "-s") {
      options.shardDepth = parseInt(args[++i], 10);
    } else if (arg === "--no-sanitize") {
      options.sanitize = false;
    } else if (arg === "--verbose" || arg === "-v") {
      options.verbose = true;
    }
  }

  // Validate input file
  if (!existsSync(inputFile)) {
    console.error(`Error: Input file not found: ${inputFile}`);
    process.exit(1);
  }

  extractJson(options).catch((error) => {
    console.error("Fatal error:", error);
    process.exit(1);
  });
}
