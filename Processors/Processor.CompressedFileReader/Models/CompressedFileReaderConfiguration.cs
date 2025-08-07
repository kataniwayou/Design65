using Shared.Processor.Models;

namespace Processor.CompressedFileReader.Models;

/// <summary>
/// Configuration extracted from AddressEntity for compressed file reading operations
/// </summary>
public class CompressedFileReaderConfiguration
{
    // ========================================
    // 1. DISCOVERY CONFIGURATION
    // ========================================
    public string FolderPath { get; set; } = string.Empty;
    public string SearchPattern { get; set; } = "*.{zip,rar,7z,gz,tar}";
    public int MaxFilesToRead { get; set; } = 50;

    // ========================================
    // 2. FILTERING CONFIGURATION
    // ========================================
    public long MinFileSize { get; set; } = 0;
    public long MaxFileSize { get; set; } = 100 * 1024 * 1024; // 100MB for compressed files

    // ========================================
    // 3. PROCESSING CONFIGURATION
    // ========================================
    public FileProcessingMode ProcessingMode { get; set; } = FileProcessingMode.LeaveUnchanged;
    public string ProcessedExtension { get; set; } = ".processed";
    public string BackupFolder { get; set; } = string.Empty;
    public bool EncodeContentToBase64 { get; set; } = false;

    // ========================================
    // 4. PERFORMANCE CONFIGURATION
    // ========================================
    public int MaxFilesToProcess { get; set; } = 50; // Lower than FileReader due to complexity
    public int ProcessingTimeoutMs { get; set; } = 600000; // 10 minutes in milliseconds
    public int FileReadTimeoutMs { get; set; } = 120000; // 2 minutes in milliseconds

    // ========================================
    // 5. ARCHIVE ANALYSIS CONFIGURATION
    // ========================================
    public int MinEntriesToList { get; set; } = 1;
    public int MaxEntriesToList { get; set; } = 100;
    public long MaxUncompressedSize { get; set; } = 500 * 1024 * 1024; // 500MB

    // ========================================
    // 6. BACKUP CONFIGURATION
    // ========================================
    public string TimestampFormat { get; set; } = "yyyyMMdd_HHmmss";
}
