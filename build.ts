import { build } from "bun";

// Build configuration
const config = {
  // Entry point for the application
  entrypoints: ["./extract.ts"],

  // Compile to standalone executable
  compile: {
    // Output filename (Bun automatically adds .exe on Windows)
    outfile: "./dist/bigjson-extractor",
    // Target platform: bun-windows-x64, bun-linux-x64, bun-darwin-arm64, etc.
    target: process.env.TARGET || "bun-windows-x64",
  },

  // Minify code to reduce binary size
  minify: true,

  // Enable bytecode compilation for faster startup
  bytecode: true,

  // Optional: Define build-time constants
  // define: {
  //   BUILD_VERSION: JSON.stringify("1.0.0"),
  //   BUILD_TIME: JSON.stringify(new Date().toISOString()),
  // },
};

console.log(`Building for target: ${config.compile.target}`);
console.log(`Output: ${config.compile.outfile}`);

// Start build process
const result = await build(config);

if (result.success) {
  console.log("\n✅ Build completed successfully!");

  // Determine actual output filename (Bun adds .exe for Windows targets)
  const isWindows = config.compile.target.startsWith("bun-windows");
  const outputFile = isWindows ? `${config.compile.outfile}.exe` : config.compile.outfile;

  console.log(`Output: ${outputFile}`);

  // File size info
  const fs = await import("node:fs/promises");
  const stats = await fs.stat(outputFile);
  const sizeMB = (stats.size / 1024 / 1024).toFixed(2);
  console.log(`Size: ${sizeMB} MB`);
} else {
  console.error("\n❌ Build failed!");
  console.error("Errors:", result.logs);
  process.exit(1);
}
