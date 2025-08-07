using System.IO.Compression;
using System.Security.Cryptography;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Processor.CompressedFileReader.Models;
using Processor.CompressedFileReader.Services;
using Processor.CompressedFileReader.Utilities;
using Shared.Correlation;
using Shared.Models;
using Shared.Processor.Application;
using Shared.Processor.Models;
using Shared.Processor.Services;
using Shared.Processor.Utilities;
using SharpCompress.Archives.Rar;
using SharpCompress.Archives.Tar;

namespace Processor.CompressedFileReader;

/// <summary>
/// CompressedFileReader processor implementation that handles compressed archives (ZIP, RAR, 7-Zip, GZIP, TAR)
/// Follows the BaseProcessorApplication pattern for console applications
/// </summary>
public class CompressedFileReaderProcessorApplication : BaseProcessorApplication
{
    /// <summary>
    /// Override to add console logging for debugging
    /// </summary>
    protected override void ConfigureLogging(ILoggingBuilder logging)
    {
        // Add console logging for debugging - this will work alongside OpenTelemetry
        logging.AddConsole();
        logging.SetMinimumLevel(LogLevel.Debug);

        // Call base implementation
        base.ConfigureLogging(logging);
    }

    /// <summary>
    /// Override to add CompressedFileReader-specific services
    /// </summary>
    protected override void ConfigureServices(IServiceCollection services, IConfiguration configuration)
    {
        // Call base implementation
        base.ConfigureServices(services, configuration);
        services.AddSingleton<ICompressedFileReaderProcessorMetricsService, CompressedFileReaderProcessorMetricsService>();

        // Add file coordination service for distributed processing
        services.AddSingleton<HybridFileCoordinationService>();
    }

    /// <summary>
    /// Override to initialize compressed file-specific metrics services
    /// </summary>
    protected override async Task InitializeCustomMetricsServicesAsync()
    {
        // Initialize compressed file metrics service to ensure meters are registered with OpenTelemetry
        var compressedFileMetricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        
        // Call base implementation
        await base.InitializeCustomMetricsServicesAsync();
    }

    /// <summary>
    /// Concrete implementation of the activity processing logic for compressed file reading
    /// This is where the specific compressed file reading business logic is implemented
    /// </summary>
    protected override async Task<IEnumerable<ProcessedActivityData>> ProcessActivityDataAsync(
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        List<AssignmentModel> entities,
        string inputData, // IGNORED per requirements
        Guid correlationId,
        CancellationToken cancellationToken = default)
    {
        var logger = ServiceProvider.GetRequiredService<ILogger<CompressedFileReaderProcessorApplication>>();
        var processingStart = DateTime.UtcNow;
        
        logger.LogInformationWithCorrelation(
            "Starting compressed file reading process - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
            processorId, stepId, executionId);
        
        try
        {
            // 1. Extract configuration from AddressEntity (same pattern)
            var config = await ExtractConfigurationFromAddressEntityAsync(entities, logger);
            
            // 2. Validate configuration (same pattern)
            await ValidateConfigurationAsync(config, logger);
            
            // 3. Discover and process files with coordination
            var results = await DiscoverAndProcessFilesWithCoordinationAsync(
                config, processorId, orchestratedFlowEntityId, stepId,
                executionId, correlationId, logger, cancellationToken);
            
            var processingDuration = DateTime.UtcNow - processingStart;
            var successCount = results.Count(r => r.Status == ActivityExecutionStatus.Completed);
            var failedCount = results.Count(r => r.Status == ActivityExecutionStatus.Failed);
            var cancelledCount = results.Count(r => r.Status == ActivityExecutionStatus.Cancelled);
            
            logger.LogInformationWithCorrelation(
                "Compressed file reading process completed - ProcessorId: {ProcessorId}, Total: {Total}, Success: {Success}, Failed: {Failed}, Cancelled: {Cancelled}, Duration: {Duration}ms",
                processorId, results.Count, successCount, failedCount, cancelledCount, processingDuration.TotalMilliseconds);
            
            return results;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, 
                "Compressed file reading process failed - ProcessorId: {ProcessorId}, StepId: {StepId}", 
                processorId, stepId);
            
            return new List<ProcessedActivityData>
            {
                new ProcessedActivityData
                {
                    Result = $"Compressed file reading process failed: {ex.Message}",
                    Status = ActivityExecutionStatus.Failed,
                    Data = new { }, // Empty data as specified
                    ProcessorName = "CompressedFileReaderProcessor",
                    Version = "1.0",
                    ExecutionId = Guid.NewGuid()
                }
            };
        }
    }

    // Same method pattern as FileReader
    private Task<CompressedFileReaderConfiguration> ExtractConfigurationFromAddressEntityAsync(
        List<AssignmentModel> entities,
        ILogger logger)
    {
        var addressAssignments = entities.OfType<AddressAssignmentModel>().ToList();

        if (addressAssignments.Count != 1)
        {
            throw new InvalidOperationException(
                $"Expected exactly 1 AddressAssignmentModel entity, but received {addressAssignments.Count}");
        }

        var addressAssignment = addressAssignments.First();
        var addressEntity = addressAssignment.Address;

        if (string.IsNullOrEmpty(addressEntity.ConnectionString))
        {
            throw new InvalidOperationException("AddressEntity.ConnectionString (folder path) cannot be empty");
        }

        if (string.IsNullOrEmpty(addressEntity.Payload))
        {
            throw new InvalidOperationException("AddressEntity.Payload (configuration JSON) cannot be empty");
        }

        // Parse JSON using shared utility (same pattern)
        if (!JsonConfigurationExtractor.TryParseJson(addressEntity.Payload, out var root))
        {
            throw new InvalidOperationException($"Invalid JSON in AddressEntity.Payload");
        }

        // Extract configuration using shared utilities (same pattern)
        var config = new CompressedFileReaderConfiguration
        {
            // From ConnectionString
            FolderPath = addressEntity.ConnectionString,

            // From Payload JSON using shared utilities (same pattern)
            SearchPattern = JsonConfigurationExtractor.GetStringValue(root, "searchPattern", "*.{zip,rar,7z,gz,tar}"),
            MaxFilesToRead = JsonConfigurationExtractor.GetIntValue(root, "maxFilesToRead", 50),
            ProcessingMode = JsonConfigurationExtractor.GetEnumValue<FileProcessingMode>(root, "processingMode", FileProcessingMode.LeaveUnchanged),
            ProcessedExtension = JsonConfigurationExtractor.GetStringValue(root, "processedExtension", ".processed"),
            BackupFolder = JsonConfigurationExtractor.GetStringValue(root, "backupFolder", string.Empty),

            // File filters (flattened)
            MinFileSize = JsonConfigurationExtractor.GetLongValue(root, "minFileSize", 0),
            MaxFileSize = JsonConfigurationExtractor.GetLongValue(root, "maxFileSize", 100 * 1024 * 1024),

            // Processing options (flattened)
            EncodeContentToBase64 = JsonConfigurationExtractor.GetBoolValue(root, "encodeContentToBase64", false),

            // Timeout settings (flattened)
            ProcessingTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "processingTimeoutMs", 600000),
            FileReadTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "fileReadTimeoutMs", 120000),

            // Advanced processing options (flattened)
            MaxFilesToProcess = JsonConfigurationExtractor.GetIntValue(root, "maxFilesToProcess", 50),

            // Archive analysis options (flattened)
            MinEntriesToList = JsonConfigurationExtractor.GetIntValue(root, "minEntriesToList", 1),
            MaxEntriesToList = JsonConfigurationExtractor.GetIntValue(root, "maxEntriesToList", 100),
            MaxUncompressedSize = JsonConfigurationExtractor.GetLongValue(root, "maxUncompressedSize", 500 * 1024 * 1024),

            // Backup configuration (flattened)
            TimestampFormat = JsonConfigurationExtractor.GetStringValue(root, "timestampFormat", "yyyyMMdd_HHmmss")
        };

        logger.LogInformationWithCorrelation(
            "Configuration extracted from AddressEntity - EntityId: {EntityId}, FolderPath: {FolderPath}, SearchPattern: {SearchPattern}, MaxFiles: {MaxFiles}, ProcessingMode: {ProcessingMode}",
            addressAssignment.EntityId, config.FolderPath, config.SearchPattern, config.MaxFilesToRead, config.ProcessingMode);

        return Task.FromResult(config);
    }

    // Same method pattern as FileReader
    private async Task ValidateConfigurationAsync(CompressedFileReaderConfiguration config, ILogger logger)
    {
        try
        {
            if (!Directory.Exists(config.FolderPath))
            {
                throw new DirectoryNotFoundException($"Folder path does not exist: {config.FolderPath}");
            }

            var testFile = Path.Combine(config.FolderPath, $"test_write_{Guid.NewGuid()}.tmp");
            await File.WriteAllTextAsync(testFile, "test");
            File.Delete(testFile);

            logger.LogInformationWithCorrelation("Folder validation successful: {FolderPath}", config.FolderPath);
        }
        catch (DirectoryNotFoundException ex)
        {
            logger.LogErrorWithCorrelation(ex, "Folder not found: {FolderPath}", config.FolderPath);
            throw;
        }
        catch (UnauthorizedAccessException ex)
        {
            logger.LogErrorWithCorrelation(ex, "No write permission for folder: {FolderPath}", config.FolderPath);
            throw new InvalidOperationException($"No write permission for folder: {config.FolderPath}", ex);
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Unexpected error validating folder: {FolderPath}", config.FolderPath);
            throw;
        }

        // Validate backup folder if needed for backup modes (same pattern)
        var backupModes = new[]
        {
            FileProcessingMode.MoveToBackup,
            FileProcessingMode.CopyToBackup,
            FileProcessingMode.BackupAndMarkProcessed,
            FileProcessingMode.BackupAndDelete
        };

        if (backupModes.Contains(config.ProcessingMode))
        {
            if (string.IsNullOrEmpty(config.BackupFolder))
            {
                throw new InvalidOperationException($"BackupFolder is required for ProcessingMode: {config.ProcessingMode}");
            }

            try
            {
                if (!Directory.Exists(config.BackupFolder))
                {
                    Directory.CreateDirectory(config.BackupFolder);
                    logger.LogInformationWithCorrelation("Created backup folder: {BackupFolder}", config.BackupFolder);
                }
            }
            catch (Exception ex)
            {
                logger.LogErrorWithCorrelation(ex, "Error creating backup folder: {BackupFolder}", config.BackupFolder);
                throw;
            }
        }

        // Validate processed extension for rename modes (same pattern)
        var renameModes = new[]
        {
            FileProcessingMode.MarkAsProcessed,
            FileProcessingMode.BackupAndMarkProcessed
        };

        if (renameModes.Contains(config.ProcessingMode))
        {
            if (string.IsNullOrEmpty(config.ProcessedExtension))
            {
                throw new InvalidOperationException($"ProcessedExtension is required for ProcessingMode: {config.ProcessingMode}");
            }
        }

        // Validate archive analysis configuration
        if (config.MinEntriesToList < 0)
        {
            throw new InvalidOperationException($"MinEntriesToList must be non-negative, but was: {config.MinEntriesToList}");
        }

        if (config.MaxEntriesToList < 1)
        {
            throw new InvalidOperationException($"MaxEntriesToList must be at least 1, but was: {config.MaxEntriesToList}");
        }

        if (config.MinEntriesToList > config.MaxEntriesToList)
        {
            throw new InvalidOperationException($"MinEntriesToList ({config.MinEntriesToList}) cannot be greater than MaxEntriesToList ({config.MaxEntriesToList})");
        }
    }

    private async Task<List<ProcessedActivityData>> DiscoverAndProcessFilesWithCoordinationAsync(
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var results = new List<ProcessedActivityData>();
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        var coordinationService = ServiceProvider.GetRequiredService<HybridFileCoordinationService>();
        var batchStartTime = DateTime.UtcNow;

        try
        {
            logger.LogInformationWithCorrelation(
                "Starting coordinated compressed file processing for folder: {FolderPath}", config.FolderPath);

            // Create file processor function that wraps the existing single file processing
            Func<string, Task> fileProcessor = async (filePath) =>
            {
                var fileResult = await ProcessSingleFileWithExceptionHandlingAsync(
                    filePath, config, processorId, orchestratedFlowEntityId, stepId,
                    executionId, correlationId, logger, cancellationToken);

                lock (results)
                {
                    results.Add(fileResult);
                }
            };

            // Use coordination service to process files with automatic strategy selection
            var processedFiles = await coordinationService.ProcessFilesAsync(
                config.FolderPath,
                config.SearchPattern,
                fileProcessor,
                config.ProcessingMode,
                cancellationToken);

            var processedCount = processedFiles.Count;

            logger.LogInformationWithCorrelation(
                "Coordinated compressed file processing completed. Processed: {ProcessedCount} files in folder: {FolderPath}",
                processedCount, config.FolderPath);

            // Record directory emptying metrics
            var batchDuration = DateTime.UtcNow - batchStartTime;
            metricsService.RecordDirectoryEmptying(batchDuration.TotalMilliseconds, processedCount, config.FolderPath);

            // If no files were processed, return a cancellation result
            if (processedCount == 0)
            {
                return new List<ProcessedActivityData>
                {
                    new ProcessedActivityData
                    {
                        Result = $"No compressed files assigned to this pod or all files already claimed in folder: {config.FolderPath}",
                        Status = ActivityExecutionStatus.Cancelled,
                        Data = new { },
                        ProcessorName = "CompressedFileReaderProcessor",
                        Version = "1.0",
                        ExecutionId = Guid.NewGuid()
                    }
                };
            }

            return results;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Unexpected error during coordinated compressed file processing: {FolderPath}", config.FolderPath);
            throw;
        }
    }

    // Same method pattern as FileReader
    private async Task<ProcessedActivityData> ProcessSingleFileWithExceptionHandlingAsync(
        string filePath,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var fileName = Path.GetFileName(filePath);
        var fileExtension = Path.GetExtension(filePath);
        var processingStart = DateTime.UtcNow;
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        CompressedFileInfo? fileInfo = null;

        // Start active processing tracking
        metricsService.IncrementActiveProcessing();

        try
        {
            // Create CompressedFileInfo object (same pattern)
            fileInfo = await CreateCompressedFileInfoAsync(filePath, logger);

            // Read file content with metrics
            var readStart = DateTime.UtcNow;
            fileInfo.FileContent = await File.ReadAllBytesAsync(fileInfo.FilePath, cancellationToken);
            var readDuration = DateTime.UtcNow - readStart;
            metricsService.RecordFileRead(readDuration.TotalMilliseconds, fileInfo.FileContent.Length, fileExtension);

            // Calculate content hash (same pattern)
            using var sha256 = SHA256.Create();
            var hashBytes = sha256.ComputeHash(fileInfo.FileContent);
            fileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

            // Detect MIME type and file type with metrics
            var analysisStart = DateTime.UtcNow;
            fileInfo.DetectedMimeType = DetectMimeType(fileInfo.FileContent, fileInfo.FileExtension);
            fileInfo.FileType = DetermineFileType(fileInfo.DetectedMimeType, fileInfo.FileExtension);
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordFileAnalysis(analysisDuration.TotalMilliseconds, fileInfo.FileType, fileExtension);

            // Extract and process individual files from archive with metrics (enhanced step)
            var extractionStart = DateTime.UtcNow;
            metricsService.IncrementActiveArchiveExtraction();
            var extractedFiles = await ExtractAndProcessArchiveContentsAsync(fileInfo, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);
            var extractionDuration = DateTime.UtcNow - extractionStart;
            metricsService.DecrementActiveArchiveExtraction();

            // Record archive extraction metrics
            var compressionRatio = fileInfo.UncompressedSize > 0 ? (double)fileInfo.FileSize / fileInfo.UncompressedSize : 0;
            metricsService.RecordArchiveExtraction(
                extractionDuration.TotalMilliseconds,
                fileInfo.ArchiveType,
                extractedFiles.Count,
                fileInfo.FileSize,
                fileInfo.UncompressedSize,
                compressionRatio);

            // Create cache data object including extracted files (universal pattern)
            var originalFileInfo = CreateProcessedFileInfoFromCompressedFileInfo(fileInfo);
            var cacheData = CacheDataFactory.CreateCompressedFileCacheDataObject(originalFileInfo, extractedFiles, processorId, orchestratedFlowEntityId, stepId, correlationId);

            // Post-process the file with metrics
            var postProcessStart = DateTime.UtcNow;
            await PostProcessFileAsync(fileInfo.FilePath, config, logger);
            var postProcessDuration = DateTime.UtcNow - postProcessStart;
            metricsService.RecordFilePostProcessing(postProcessDuration.TotalMilliseconds, config.ProcessingMode.ToString(), fileExtension);

            var processingDuration = DateTime.UtcNow - processingStart;

            // Calculate throughput
            var throughputBytesPerSecond = fileInfo.FileContent.Length / (processingDuration.TotalSeconds > 0 ? processingDuration.TotalSeconds : 0.001);

            // Record successful processing metrics (archive-level)
            metricsService.RecordFileProcessingSuccess(
                processingDuration.TotalMilliseconds,
                fileInfo.FileContent.Length,
                throughputBytesPerSecond,
                fileInfo.FileType,
                config.ProcessingMode.ToString());

            // Record successful archive processing metrics (compressed-specific)
            metricsService.RecordArchiveProcessingSuccess(
                processingDuration.TotalMilliseconds,
                fileInfo.FileSize,
                fileInfo.UncompressedSize,
                extractedFiles.Count,
                fileInfo.ArchiveType,
                config.ProcessingMode.ToString());

            // Record security warnings if any
            if (fileInfo.SecurityWarnings.Length > 0)
            {
                metricsService.RecordArchiveSecurityWarnings(
                    fileInfo.SecurityWarnings.Length,
                    fileInfo.ArchiveType,
                    fileInfo.SecurityWarnings);
            }

            // Record overall compressed file processing (original method)
            metricsService.RecordCompressedFileProcessed(
                fileInfo.ArchiveType,
                processingDuration.TotalMilliseconds,
                fileInfo.FileSize,
                fileInfo.UncompressedSize,
                compressionRatio,
                fileInfo.TotalEntries,
                fileInfo.SecurityWarnings.Length);

            logger.LogInformationWithCorrelation(
                "Successfully processed compressed file: {FileName}, Size: {FileSize} bytes, Type: {FileType}, Entries: {Entries}, Duration: {Duration}ms",
                fileInfo.FileName, fileInfo.FileSize, fileInfo.FileType, fileInfo.TotalEntries, processingDuration.TotalMilliseconds);

            return new ProcessedActivityData
            {
                Result = $"Compressed file '{fileName}' processed successfully using {config.ProcessingMode} mode - {fileInfo.TotalEntries} entries, {extractedFiles.Count} files extracted",
                Status = ActivityExecutionStatus.Completed,
                Data = cacheData,
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (FileNotFoundException ex)
        {
            logger.LogErrorWithCorrelation(ex, "File not found during processing: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("FileNotFound", fileInfo?.ArchiveType ?? "Unknown");

            return new ProcessedActivityData
            {
                Result = $"File not found: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (UnauthorizedAccessException ex)
        {
            logger.LogErrorWithCorrelation(ex, "Access denied to file: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("AccessDenied", fileInfo?.ArchiveType ?? "Unknown");

            return new ProcessedActivityData
            {
                Result = $"Access denied to file: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (IOException ex)
        {
            logger.LogErrorWithCorrelation(ex, "File is in use: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("FileInUse", fileInfo?.ArchiveType ?? "Unknown");

            return new ProcessedActivityData
            {
                Result = $"File is in use: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (OperationCanceledException)
        {
            logger.LogWarningWithCorrelation("File processing cancelled: {FileName}", fileName);
            // Don't record cancellation as a failure metric

            return new ProcessedActivityData
            {
                Result = $"File processing cancelled: '{fileName}'",
                Status = ActivityExecutionStatus.Cancelled,
                Data = new { },
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Unexpected error processing file: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("process", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("UnexpectedError", fileInfo?.ArchiveType ?? "Unknown");

            return new ProcessedActivityData
            {
                Result = $"Unexpected error processing file '{fileName}': {ex.Message}",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "CompressedFileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        finally
        {
            // Always decrement active processing count
            metricsService.DecrementActiveProcessing();
        }
    }

    // Same method pattern as FileReader
    private Task<CompressedFileInfo> CreateCompressedFileInfoAsync(string filePath, ILogger logger)
    {
        try
        {
            var systemFileInfo = new System.IO.FileInfo(filePath);

            return Task.FromResult(new CompressedFileInfo
            {
                FileName = systemFileInfo.Name,
                FilePath = filePath,
                FileSize = systemFileInfo.Length,
                CreatedDate = systemFileInfo.CreationTime,
                ModifiedDate = systemFileInfo.LastWriteTime,
                FileExtension = systemFileInfo.Extension
            });
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error creating CompressedFileInfo: {FilePath}", filePath);
            throw;
        }
    }

    // Same method pattern as FileReader
    private string DetectMimeType(byte[] fileContent, string fileExtension)
    {
        return CompressedMimeTypeDetector.DetectMimeType(fileContent, fileExtension);
    }

    // Same method pattern as FileReader
    private string DetermineFileType(string mimeType, string fileExtension)
    {
        return CompressedFileTypeClassifier.DetermineFileType(mimeType, fileExtension);
    }

    // Enhanced method for extracting and processing individual files from archives
    private async Task<List<ProcessedFileInfo>> ExtractAndProcessArchiveContentsAsync(
        CompressedFileInfo fileInfo,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var extractedFiles = new List<ProcessedFileInfo>();

        try
        {
            // Always analyze archive contents (simplified from FileReaderProcessor alignment)
            logger.LogDebugWithCorrelation("Starting archive content analysis for: {FileName}", fileInfo.FileName);

            switch (fileInfo.DetectedMimeType)
            {
                case "application/zip":
                    extractedFiles = await ExtractAndProcessZipFileAsync(fileInfo, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);
                    break;

                case "application/x-tar":
                    extractedFiles = await ExtractAndProcessTarFileAsync(fileInfo, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);
                    break;

                case "application/gzip":
                    extractedFiles = await ExtractAndProcessGzipFileAsync(fileInfo, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);
                    break;

                case "application/x-rar-compressed":
                    extractedFiles = await ExtractAndProcessRarFileAsync(fileInfo, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);
                    break;

                default:
                    logger.LogDebugWithCorrelation("Unsupported compressed file type for extraction: {MimeType}", fileInfo.DetectedMimeType);
                    break;
            }

            logger.LogInformationWithCorrelation(
                "Extracted and processed {ExtractedCount} files from archive: {FileName}",
                extractedFiles.Count, fileInfo.FileName);

            return extractedFiles;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error extracting and processing archive contents: {FileName}", fileInfo.FileName);

            // Record archive processing failure
            var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
            metricsService.RecordArchiveProcessingFailure("extract", fileInfo.ArchiveType, "ArchiveExtraction");

            // Don't throw - extraction failure shouldn't fail the entire archive processing
            return extractedFiles;
        }
    }

    private async Task<List<ProcessedFileInfo>> ExtractAndProcessZipFileAsync(
        CompressedFileInfo fileInfo,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var extractedFiles = new List<ProcessedFileInfo>();
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        var analysisStart = DateTime.UtcNow;

        using var stream = new MemoryStream(fileInfo.FileContent);
        using var archive = new ZipArchive(stream, ZipArchiveMode.Read);

        var entries = new List<ArchiveEntry>();
        long totalUncompressed = 0;
        var securityWarnings = new List<string>();
        var processedEntryCount = 0;

        foreach (var entry in archive.Entries.Take(config.MaxEntriesToList))
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Skip directories
            if (string.IsNullOrEmpty(entry.Name))
            {
                continue;
            }

            var archiveEntry = new ArchiveEntry
            {
                Name = entry.Name,
                FullPath = entry.FullName,
                CompressedSize = entry.CompressedLength,
                UncompressedSize = entry.Length,
                CompressionRatio = entry.Length > 0 ? (double)entry.CompressedLength / entry.Length : 0,
                LastModified = entry.LastWriteTime.DateTime,
                IsDirectory = false,
                FileType = DetermineEntryFileType(entry.Name)
            };

            // Security checks
            if (IsSuspiciousEntry(archiveEntry, config))
            {
                archiveEntry.IsSuspicious = true;
                securityWarnings.Add($"Suspicious entry: {archiveEntry.Name}");
                logger.LogWarningWithCorrelation("Skipping suspicious archive entry: {EntryName}", archiveEntry.Name);

                // Record archive processing failure for security reasons
                metricsService.RecordArchiveProcessingFailure("security", "ZIP", "SuspiciousEntry");

                continue;
            }

            // Extract and process individual file (same pattern as FileReader)
            try
            {
                var extractedFileInfo = await ExtractAndProcessSingleArchiveEntryAsync(
                    entry, archiveEntry, fileInfo.FileName, config, processorId, orchestratedFlowEntityId, stepId, correlationId, logger, cancellationToken);

                if (extractedFileInfo != null)
                {
                    extractedFiles.Add(extractedFileInfo);
                }
            }
            catch (Exception ex)
            {
                logger.LogErrorWithCorrelation(ex, "Error processing archive entry: {EntryName} from {ArchiveName}", archiveEntry.Name, fileInfo.FileName);

                // Record archive processing failure for individual entry
                metricsService.RecordArchiveProcessingFailure("extract", "ZIP", "EntryExtraction");

                // Continue processing other entries
            }

            entries.Add(archiveEntry);
            totalUncompressed += entry.Length;
            processedEntryCount++;

            // Log progress for large archives
            if (processedEntryCount % 50 == 0)
            {
                logger.LogDebugWithCorrelation(
                    "Processed {ProcessedEntries} entries from archive: {ArchiveName}",
                    processedEntryCount, fileInfo.FileName);
            }
        }

        // Validate total uncompressed size
        if (totalUncompressed > config.MaxUncompressedSize)
        {
            securityWarnings.Add($"Archive uncompressed size ({totalUncompressed} bytes) exceeds limit ({config.MaxUncompressedSize} bytes)");
            logger.LogWarningWithCorrelation("ZIP archive exceeds uncompressed size limit: {FileName}", fileInfo.FileName);

            // Record archive processing failure for security reasons
            metricsService.RecordArchiveProcessingFailure("security", "ZIP", "SizeLimit");
        }

        // Update archive metadata (same as before)
        fileInfo.ArchiveType = "ZIP";
        fileInfo.UncompressedSize = totalUncompressed;
        fileInfo.CompressionRatio = totalUncompressed > 0 ? (double)fileInfo.FileSize / totalUncompressed : 0;
        fileInfo.TotalEntries = archive.Entries.Count;
        fileInfo.Entries = entries;
        fileInfo.IntegrityValid = true;
        fileInfo.SecurityWarnings = securityWarnings.ToArray();

        // Record archive analysis metrics
        var analysisDuration = DateTime.UtcNow - analysisStart;
        metricsService.RecordArchiveAnalysis("ZIP", analysisDuration.TotalMilliseconds, archive.Entries.Count);

        return extractedFiles;
    }

    // Core method for processing individual extracted files (same pattern as FileReader)
    private async Task<ProcessedFileInfo?> ExtractAndProcessSingleArchiveEntryAsync(
        ZipArchiveEntry entry,
        ArchiveEntry archiveEntry,
        string parentArchiveName,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var processingStart = DateTime.UtcNow;
        var fileExtension = Path.GetExtension(entry.Name);
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();

        try
        {
            // Extract file content from archive entry
            using var entryStream = entry.Open();
            using var memoryStream = new MemoryStream();
            await entryStream.CopyToAsync(memoryStream, cancellationToken);
            var extractedContent = memoryStream.ToArray();

            // Create ProcessedFileInfo for the extracted file (same pattern as FileReader)
            var extractedFileInfo = new ProcessedFileInfo
            {
                FileName = entry.Name,
                FilePath = $"{parentArchiveName}\\{entry.FullName}", // Virtual path within archive
                FileSize = extractedContent.Length,
                CreatedDate = DateTime.UtcNow, // Use current time for extracted files
                ModifiedDate = entry.LastWriteTime.DateTime,
                FileExtension = fileExtension,
                FileContent = extractedContent
            };

            // Calculate content hash (same pattern as FileReader)
            using var sha256 = SHA256.Create();
            var hashBytes = sha256.ComputeHash(extractedContent);
            extractedFileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

            // Detect MIME type and file type (same pattern as FileReader)
            extractedFileInfo.DetectedMimeType = MimeTypeDetector.DetectMimeType(extractedContent, fileExtension);
            extractedFileInfo.FileType = FileTypeClassifier.DetermineFileType(extractedFileInfo.DetectedMimeType, fileExtension);

            var processingDuration = DateTime.UtcNow - processingStart;

            // Record extracted file processing metrics
            metricsService.RecordExtractedFileProcessing(
                processingDuration.TotalMilliseconds,
                extractedFileInfo.FileType,
                extractedContent.Length,
                "ZIP"); // Archive type - could be passed as parameter

            logger.LogDebugWithCorrelation(
                "Successfully extracted and processed file: {FileName} from archive: {ArchiveName}, Size: {FileSize} bytes, Type: {FileType}, Duration: {Duration}ms",
                extractedFileInfo.FileName, parentArchiveName, extractedFileInfo.FileSize, extractedFileInfo.FileType, processingDuration.TotalMilliseconds);

            // Return ProcessedFileInfo (will be converted to cache data by factory)
            return extractedFileInfo;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error extracting and processing archive entry: {EntryName} from {ArchiveName}", entry.Name, parentArchiveName);
            metricsService.RecordFileProcessingFailure("extract", fileExtension, "CompressedFileExtraction");

            // Return null for failed extractions - they will be filtered out
            return null;
        }
    }

    /// <summary>
    /// Convert CompressedFileInfo to ProcessedFileInfo for universal cache data structure
    /// </summary>
    private ProcessedFileInfo CreateProcessedFileInfoFromCompressedFileInfo(CompressedFileInfo compressedFileInfo)
    {
        return new ProcessedFileInfo
        {
            FileName = compressedFileInfo.FileName,
            FilePath = compressedFileInfo.FilePath,
            FileSize = compressedFileInfo.FileSize,
            CreatedDate = compressedFileInfo.CreatedDate,
            ModifiedDate = compressedFileInfo.ModifiedDate,
            FileExtension = compressedFileInfo.FileExtension,
            DetectedMimeType = compressedFileInfo.DetectedMimeType,
            FileType = compressedFileInfo.FileType,
            ContentHash = compressedFileInfo.ContentHash,
            FileContent = compressedFileInfo.FileContent
        };
    }

    private async Task<List<ProcessedFileInfo>> ExtractAndProcessGzipFileAsync(
        CompressedFileInfo fileInfo,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var extractedFiles = new List<ProcessedFileInfo>();
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        var analysisStart = DateTime.UtcNow;

        try
        {
            using var stream = new MemoryStream(fileInfo.FileContent);
            using var gzipStream = new GZipStream(stream, CompressionMode.Decompress);
            using var decompressedStream = new MemoryStream();

            await gzipStream.CopyToAsync(decompressedStream, cancellationToken);
            var decompressedContent = decompressedStream.ToArray();

            // Update archive metadata
            fileInfo.ArchiveType = "GZIP";
            fileInfo.UncompressedSize = decompressedContent.Length;
            fileInfo.CompressionRatio = decompressedContent.Length > 0 ? (double)fileInfo.FileSize / decompressedContent.Length : 0;
            fileInfo.TotalEntries = 1; // GZIP typically contains one file
            fileInfo.IntegrityValid = true;

            // Security check
            if (decompressedContent.Length > config.MaxUncompressedSize)
            {
                fileInfo.SecurityWarnings = new[] { $"Uncompressed size ({decompressedContent.Length} bytes) exceeds limit" };
                logger.LogWarningWithCorrelation("GZIP file exceeds size limit: {FileName}", fileInfo.FileName);

                // Record archive processing failure for security reasons
                metricsService.RecordArchiveProcessingFailure("security", "GZIP", "SizeLimit");

                return extractedFiles;
            }

            // Process the decompressed content as a single file (same pattern as FileReader)
            var decompressedFileName = Path.GetFileNameWithoutExtension(fileInfo.FileName); // Remove .gz extension
            var decompressedFileExtension = Path.GetExtension(decompressedFileName);

            var extractedFileInfo = new ProcessedFileInfo
            {
                FileName = decompressedFileName,
                FilePath = $"{fileInfo.FileName}\\{decompressedFileName}", // Virtual path
                FileSize = decompressedContent.Length,
                CreatedDate = DateTime.UtcNow,
                ModifiedDate = fileInfo.ModifiedDate,
                FileExtension = decompressedFileExtension,
                FileContent = decompressedContent
            };

            // Calculate content hash (same pattern as FileReader)
            using var sha256 = SHA256.Create();
            var hashBytes = sha256.ComputeHash(decompressedContent);
            extractedFileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

            // Detect MIME type and file type (same pattern as FileReader)
            extractedFileInfo.DetectedMimeType = MimeTypeDetector.DetectMimeType(decompressedContent, decompressedFileExtension);
            extractedFileInfo.FileType = FileTypeClassifier.DetermineFileType(extractedFileInfo.DetectedMimeType, decompressedFileExtension);

            // Add extracted file to list
            extractedFiles.Add(extractedFileInfo);

            logger.LogDebugWithCorrelation(
                "Successfully extracted and processed GZIP content: {FileName}, Size: {FileSize} bytes, Type: {FileType}",
                decompressedFileName, decompressedContent.Length, extractedFileInfo.FileType);

            // Record archive analysis metrics
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("GZIP", analysisDuration.TotalMilliseconds, 1); // GZIP contains 1 file
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error extracting and processing GZIP file: {FileName}", fileInfo.FileName);
            fileInfo.IntegrityValid = false;
            fileInfo.SecurityWarnings = new[] { "Failed to decompress GZIP file - possibly corrupted" };

            // Record archive processing failure
            metricsService.RecordArchiveProcessingFailure("extract", "GZIP", "GzipExtraction");

            // Record archive analysis failure
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("GZIP", analysisDuration.TotalMilliseconds, 0); // Failed analysis
        }

        return extractedFiles;
    }

    private async Task<List<ProcessedFileInfo>> ExtractAndProcessTarFileAsync(
        CompressedFileInfo fileInfo,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var extractedFiles = new List<ProcessedFileInfo>();
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        var analysisStart = DateTime.UtcNow;

        try
        {
            using var stream = new MemoryStream(fileInfo.FileContent);
            using var archive = TarArchive.Open(stream);

            var entries = new List<ArchiveEntry>();
            long totalUncompressed = 0;
            var securityWarnings = new List<string>();
            var processedEntryCount = 0;

            foreach (var entry in archive.Entries.Where(e => !e.IsDirectory).Take(config.MaxEntriesToList))
            {
                cancellationToken.ThrowIfCancellationRequested();

                var archiveEntry = new ArchiveEntry
                {
                    Name = Path.GetFileName(entry.Key) ?? string.Empty,
                    FullPath = entry.Key ?? string.Empty,
                    CompressedSize = entry.CompressedSize,
                    UncompressedSize = entry.Size,
                    CompressionRatio = entry.Size > 0 ? (double)entry.CompressedSize / entry.Size : 0,
                    LastModified = entry.LastModifiedTime ?? DateTime.UtcNow,
                    IsDirectory = entry.IsDirectory,
                    FileType = DetermineEntryFileType(entry.Key ?? string.Empty)
                };

                // Security checks
                if (IsSuspiciousEntry(archiveEntry, config))
                {
                    archiveEntry.IsSuspicious = true;
                    securityWarnings.Add($"Suspicious entry: {archiveEntry.Name}");
                    logger.LogWarningWithCorrelation("Skipping suspicious TAR entry: {EntryName}", archiveEntry.Name);

                    // Record archive processing failure for security reasons
                    metricsService.RecordArchiveProcessingFailure("security", "TAR", "SuspiciousEntry");

                    continue;
                }

                entries.Add(archiveEntry);
                totalUncompressed += archiveEntry.UncompressedSize;

                // Always extract and process individual files (simplified from FileReaderProcessor alignment)
                try
                {
                    using var entryStream = entry.OpenEntryStream();
                    using var extractedStream = new MemoryStream();
                    await entryStream.CopyToAsync(extractedStream, cancellationToken);
                    var extractedContent = extractedStream.ToArray();

                    // Security check for extracted content size
                    if (extractedContent.Length > config.MaxUncompressedSize)
                    {
                        securityWarnings.Add($"Extracted file too large: {archiveEntry.Name}");
                        logger.LogWarningWithCorrelation("Skipping oversized TAR entry: {EntryName}", archiveEntry.Name);
                        continue;
                    }

                    // Create ProcessedFileInfo for the extracted file (same pattern as FileReader)
                    var extractedFileInfo = new ProcessedFileInfo
                    {
                        FileName = archiveEntry.Name,
                        FilePath = $"{fileInfo.FileName}\\{archiveEntry.FullPath}", // Virtual path within archive
                        FileSize = extractedContent.Length,
                        CreatedDate = DateTime.UtcNow, // Use current time for extracted files
                        ModifiedDate = archiveEntry.LastModified,
                        FileExtension = Path.GetExtension(archiveEntry.Name),
                        FileContent = extractedContent
                    };

                    // Calculate content hash (same pattern as FileReader)
                    using var sha256 = SHA256.Create();
                    var hashBytes = sha256.ComputeHash(extractedContent);
                    extractedFileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

                    // Detect MIME type and file type (same pattern as FileReader)
                    extractedFileInfo.DetectedMimeType = MimeTypeDetector.DetectMimeType(extractedContent, extractedFileInfo.FileExtension);
                    extractedFileInfo.FileType = FileTypeClassifier.DetermineFileType(extractedFileInfo.DetectedMimeType, extractedFileInfo.FileExtension);

                    // Add extracted file to list
                    extractedFiles.Add(extractedFileInfo);
                    processedEntryCount++;

                    logger.LogDebugWithCorrelation(
                        "Successfully extracted and processed TAR entry: {EntryName}, Size: {FileSize} bytes, Type: {FileType}",
                        archiveEntry.Name, extractedContent.Length, extractedFileInfo.FileType);
                }
                catch (Exception entryEx)
                {
                    logger.LogWarningWithCorrelation(entryEx, "Failed to extract TAR entry: {EntryName}", archiveEntry.Name);
                    securityWarnings.Add($"Failed to extract: {archiveEntry.Name}");

                    // Record archive processing failure for individual entry
                    metricsService.RecordArchiveProcessingFailure("extract", "TAR", "EntryExtraction");
                }
            }

            // Update archive metadata
            fileInfo.ArchiveType = "TAR";
            fileInfo.UncompressedSize = totalUncompressed;
            fileInfo.CompressionRatio = totalUncompressed > 0 ? (double)fileInfo.FileSize / totalUncompressed : 0;
            fileInfo.TotalEntries = entries.Count;
            fileInfo.IntegrityValid = true;
            fileInfo.SecurityWarnings = securityWarnings.ToArray();

            logger.LogInformationWithCorrelation(
                "Successfully processed TAR archive: {FileName}, Entries: {EntryCount}, Processed: {ProcessedCount}, Uncompressed: {UncompressedSize} bytes",
                fileInfo.FileName, entries.Count, processedEntryCount, totalUncompressed);

            // Record archive analysis metrics
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("TAR", analysisDuration.TotalMilliseconds, entries.Count);
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error extracting and processing TAR file: {FileName}", fileInfo.FileName);
            fileInfo.IntegrityValid = false;
            fileInfo.SecurityWarnings = new[] { "Failed to process TAR file - possibly corrupted or unsupported format" };

            // Record archive processing failure
            metricsService.RecordArchiveProcessingFailure("extract", "TAR", "TarExtraction");

            // Record archive analysis failure
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("TAR", analysisDuration.TotalMilliseconds, 0);
        }

        return extractedFiles;
    }

    private async Task<List<ProcessedFileInfo>> ExtractAndProcessRarFileAsync(
        CompressedFileInfo fileInfo,
        CompressedFileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var extractedFiles = new List<ProcessedFileInfo>();
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileReaderProcessorMetricsService>();
        var analysisStart = DateTime.UtcNow;

        try
        {
            using var stream = new MemoryStream(fileInfo.FileContent);
            using var archive = RarArchive.Open(stream);

            var entries = new List<ArchiveEntry>();
            long totalUncompressed = 0;
            var securityWarnings = new List<string>();
            var processedEntryCount = 0;

            foreach (var entry in archive.Entries.Where(e => !e.IsDirectory).Take(config.MaxEntriesToList))
            {
                cancellationToken.ThrowIfCancellationRequested();

                var archiveEntry = new ArchiveEntry
                {
                    Name = entry.Key ?? string.Empty,
                    FullPath = entry.Key ?? string.Empty,
                    CompressedSize = entry.CompressedSize,
                    UncompressedSize = entry.Size,
                    CompressionRatio = entry.Size > 0 ? (double)entry.CompressedSize / entry.Size : 0,
                    LastModified = entry.LastModifiedTime ?? DateTime.UtcNow,
                    IsDirectory = entry.IsDirectory,
                    FileType = DetermineEntryFileType(entry.Key ?? string.Empty)
                };

                // Security checks
                if (IsSuspiciousEntry(archiveEntry, config))
                {
                    archiveEntry.IsSuspicious = true;
                    securityWarnings.Add($"Suspicious entry: {archiveEntry.Name}");
                    logger.LogWarningWithCorrelation("Skipping suspicious RAR entry: {EntryName}", archiveEntry.Name);

                    // Record archive processing failure for security reasons
                    metricsService.RecordArchiveProcessingFailure("security", "RAR", "SuspiciousEntry");

                    continue;
                }

                entries.Add(archiveEntry);
                totalUncompressed += archiveEntry.UncompressedSize;

                // Always extract and process individual files (simplified from FileReaderProcessor alignment)
                try
                {
                    using var entryStream = entry.OpenEntryStream();
                    using var extractedStream = new MemoryStream();
                    await entryStream.CopyToAsync(extractedStream, cancellationToken);
                    var extractedContent = extractedStream.ToArray();

                    // Security check for extracted content size
                    if (extractedContent.Length > config.MaxUncompressedSize)
                    {
                        securityWarnings.Add($"Extracted file too large: {archiveEntry.Name}");
                        logger.LogWarningWithCorrelation("Skipping oversized RAR entry: {EntryName}", archiveEntry.Name);
                        continue;
                    }

                        var extractedFileInfo = new ProcessedFileInfo
                        {
                            FileName = archiveEntry.Name ?? string.Empty,
                            FilePath = $"{fileInfo.FileName}\\{archiveEntry.FullPath}",
                            FileSize = extractedContent.Length,
                            CreatedDate = DateTime.UtcNow,
                            ModifiedDate = archiveEntry.LastModified,
                            FileExtension = Path.GetExtension(archiveEntry.Name ?? string.Empty) ?? string.Empty,
                            FileContent = extractedContent
                        };

                        // Calculate content hash
                        using var sha256 = SHA256.Create();
                        var hashBytes = sha256.ComputeHash(extractedContent);
                        extractedFileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

                        // Detect MIME type and file type
                        extractedFileInfo.DetectedMimeType = MimeTypeDetector.DetectMimeType(extractedContent, extractedFileInfo.FileExtension);
                        extractedFileInfo.FileType = FileTypeClassifier.DetermineFileType(extractedFileInfo.DetectedMimeType, extractedFileInfo.FileExtension);

                        // Add extracted file to list
                        extractedFiles.Add(extractedFileInfo);

                        processedEntryCount++;

                        logger.LogDebugWithCorrelation(
                            "Successfully extracted and processed RAR entry: {EntryName}, Size: {FileSize} bytes, Type: {FileType}",
                            archiveEntry.Name, extractedContent.Length, extractedFileInfo.FileType);
                    }
                    catch (Exception entryEx)
                    {
                        logger.LogWarningWithCorrelation(entryEx, "Failed to extract RAR entry: {EntryName}", archiveEntry.Name);
                        securityWarnings.Add($"Failed to extract: {archiveEntry.Name}");

                        // Record archive processing failure for individual entry
                        metricsService.RecordArchiveProcessingFailure("extract", "RAR", "EntryExtraction");
                    }
            }

            // Update archive metadata
            fileInfo.ArchiveType = "RAR";
            fileInfo.UncompressedSize = totalUncompressed;
            fileInfo.CompressionRatio = totalUncompressed > 0 ? (double)fileInfo.FileSize / totalUncompressed : 0;
            fileInfo.TotalEntries = entries.Count;
            fileInfo.IntegrityValid = true;
            fileInfo.SecurityWarnings = securityWarnings.ToArray();
            fileInfo.Entries = entries;

            logger.LogInformationWithCorrelation(
                "Successfully analyzed RAR archive: {FileName}, Entries: {EntryCount}, Extracted: {ExtractedCount}, Compression: {CompressionRatio:P2}",
                fileInfo.FileName, entries.Count, processedEntryCount, fileInfo.CompressionRatio);

            // Record archive analysis metrics
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("RAR", analysisDuration.TotalMilliseconds, entries.Count);
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error extracting and processing RAR file: {FileName}", fileInfo.FileName);
            fileInfo.IntegrityValid = false;
            fileInfo.SecurityWarnings = new[] { "Failed to process RAR file - possibly corrupted or unsupported format" };

            // Record archive processing failure
            metricsService.RecordArchiveProcessingFailure("extract", "RAR", "RarExtraction");

            // Record archive analysis failure
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordArchiveAnalysis("RAR", analysisDuration.TotalMilliseconds, 0);
        }

        return extractedFiles;
    }

    private bool IsSuspiciousEntry(ArchiveEntry entry, CompressedFileReaderConfiguration config)
    {
        // Check for path traversal
        if (entry.FullPath.Contains("..") || entry.FullPath.StartsWith("/") || entry.FullPath.Contains("\\..\\"))
            return true;

        // Check for extremely high compression ratio (zip bomb indicator)
        if (entry.CompressionRatio < 0.01 && entry.UncompressedSize > 10 * 1024 * 1024)
            return true;

        return false;
    }

    private string DetermineEntryFileType(string fileName)
    {
        var extension = Path.GetExtension(fileName).ToLowerInvariant();
        return extension switch
        {
            ".txt" => "Text File",
            ".pdf" => "PDF Document",
            ".docx" => "Word Document",
            ".xlsx" => "Excel Spreadsheet",
            ".jpg" or ".jpeg" => "JPEG Image",
            ".png" => "PNG Image",
            ".html" => "Web Page",
            ".css" => "Stylesheet",
            ".js" => "JavaScript",
            ".json" => "JSON Data",
            ".xml" => "XML Data",
            _ => "Unknown File"
        };
    }



    private Task PostProcessFileAsync(
        string filePath,
        CompressedFileReaderConfiguration config,
        ILogger logger)
    {
        try
        {
            switch (config.ProcessingMode)
            {
                case FileProcessingMode.LeaveUnchanged:
                    logger.LogDebugWithCorrelation("Left compressed file unchanged: {FilePath}", filePath);
                    break;

                case FileProcessingMode.MarkAsProcessed:
                    var processedPath = filePath + config.ProcessedExtension;
                    File.Move(filePath, processedPath);
                    logger.LogDebugWithCorrelation("Marked compressed file as processed: {FilePath} -> {ProcessedPath}",
                        filePath, processedPath);
                    break;

                case FileProcessingMode.Delete:
                    File.Delete(filePath);
                    logger.LogDebugWithCorrelation("Deleted compressed file: {FilePath}", filePath);
                    break;

                case FileProcessingMode.MoveToBackup:
                    MoveToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.CopyToBackup:
                    CopyToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.BackupAndMarkProcessed:
                    CopyToBackup(filePath, config, logger);
                    var processedPath2 = filePath + config.ProcessedExtension;
                    File.Move(filePath, processedPath2);
                    logger.LogDebugWithCorrelation("Backed up and marked compressed file as processed: {FilePath}", filePath);
                    break;

                case FileProcessingMode.BackupAndDelete:
                    CopyToBackup(filePath, config, logger);
                    File.Delete(filePath);
                    logger.LogDebugWithCorrelation("Backed up and deleted compressed file: {FilePath}", filePath);
                    break;

                default:
                    logger.LogWarningWithCorrelation("Unknown processing mode: {ProcessingMode} for compressed file: {FilePath}",
                        config.ProcessingMode, filePath);
                    break;
            }
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Error during post-processing: {FilePath}", filePath);
            throw;
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Moves compressed file to backup folder with timestamped naming
    /// </summary>
    private void MoveToBackup(string filePath, CompressedFileReaderConfiguration config, ILogger logger)
    {
        var fileName = Path.GetFileName(filePath);
        var nameWithoutExt = Path.GetFileNameWithoutExtension(fileName);
        var extension = Path.GetExtension(fileName);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{nameWithoutExt}_{timestamp}{extension}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Handle unlikely timestamp collisions
        var counter = 1;
        var originalBackupPath = backupPath;
        while (File.Exists(backupPath))
        {
            backupPath = Path.Combine(config.BackupFolder, $"{nameWithoutExt}_{timestamp}_{counter}{extension}");
            counter++;
        }

        File.Move(filePath, backupPath);
        logger.LogDebugWithCorrelation("Moved compressed file to backup: {FilePath} -> {BackupPath}",
            filePath, backupPath);
    }

    /// <summary>
    /// Copies compressed file to backup folder with timestamped naming
    /// </summary>
    private void CopyToBackup(string filePath, CompressedFileReaderConfiguration config, ILogger logger)
    {
        var fileName = Path.GetFileName(filePath);
        var nameWithoutExt = Path.GetFileNameWithoutExtension(fileName);
        var extension = Path.GetExtension(fileName);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{nameWithoutExt}_{timestamp}{extension}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Handle unlikely timestamp collisions
        var counter = 1;
        var originalBackupPath = backupPath;
        while (File.Exists(backupPath))
        {
            backupPath = Path.Combine(config.BackupFolder, $"{nameWithoutExt}_{timestamp}_{counter}{extension}");
            counter++;
        }

        File.Copy(filePath, backupPath);
        logger.LogInformationWithCorrelation("Created backup copy of compressed file: {FilePath} -> {BackupPath}",
            filePath, backupPath);
    }

}
