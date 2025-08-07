using System.Security.Cryptography;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Processor.FileReader.Models;
using Processor.FileReader.Services;
using Shared.Correlation;
using Shared.Models;
using Shared.Processor.Application;
using Shared.Processor.Models;
using Shared.Processor.Services;
using Shared.Processor.Utilities;

namespace Processor.FileReader;

/// <summary>
/// FileReader processor implementation that handles regular files (documents, images, text files, etc.)
/// Follows the BaseProcessorApplication pattern for console applications
/// </summary>
public class FileReaderProcessorApplication : BaseProcessorApplication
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
    /// Override to add FileReader-specific services
    /// </summary>
    protected override void ConfigureServices(IServiceCollection services, IConfiguration configuration)
    {
        // Call base implementation
        base.ConfigureServices(services, configuration);
        services.AddSingleton<IFileReaderProcessorMetricsService, FileReaderProcessorMetricsService>();

        // Add file coordination service for distributed processing
        services.AddSingleton<HybridFileCoordinationService>();
    }

    /// <summary>
    /// Override to initialize file-specific metrics services
    /// </summary>
    protected override async Task InitializeCustomMetricsServicesAsync()
    {
        // Initialize file metrics service to ensure meters are registered with OpenTelemetry
        var fileMetricsService = ServiceProvider.GetRequiredService<IFileReaderProcessorMetricsService>();
        
        // Call base implementation
        await base.InitializeCustomMetricsServicesAsync();
    }

    /// <summary>
    /// Concrete implementation of the activity processing logic for file reading
    /// This is where the specific file reading business logic is implemented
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
        var logger = ServiceProvider.GetRequiredService<ILogger<FileReaderProcessorApplication>>();
        var processingStart = DateTime.UtcNow;
        
        logger.LogInformationWithCorrelation(
            "Starting file reading process - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
            processorId, stepId, executionId);
        
        try
        {
            // 1. Extract configuration from AddressEntity
            var config = await ExtractConfigurationFromAddressEntityAsync(entities, logger);
            
            // 2. Validate configuration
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
                "File reading process completed - ProcessorId: {ProcessorId}, Total: {Total}, Success: {Success}, Failed: {Failed}, Cancelled: {Cancelled}, Duration: {Duration}ms",
                processorId, results.Count, successCount, failedCount, cancelledCount, processingDuration.TotalMilliseconds);
            
            return results;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, 
                "File reading process failed - ProcessorId: {ProcessorId}, StepId: {StepId}", 
                processorId, stepId);
            
            return new List<ProcessedActivityData>
            {
                new ProcessedActivityData
                {
                    Result = $"File reading process failed: {ex.Message}",
                    Status = ActivityExecutionStatus.Failed,
                    Data = new { }, // Empty data as specified
                    ProcessorName = "FileReaderProcessor",
                    Version = "1.0",
                    ExecutionId = Guid.NewGuid()
                }
            };
        }
    }

    private Task<FileReaderConfiguration> ExtractConfigurationFromAddressEntityAsync(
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

        // Parse JSON using shared utility
        if (!JsonConfigurationExtractor.TryParseJson(addressEntity.Payload, out var root))
        {
            throw new InvalidOperationException($"Invalid JSON in AddressEntity.Payload");
        }

        // Extract configuration using shared utilities
        var config = new FileReaderConfiguration
        {
            // From ConnectionString
            FolderPath = addressEntity.ConnectionString,

            // From Payload JSON using shared utilities
            SearchPattern = JsonConfigurationExtractor.GetStringValue(root, "searchPattern", "*.*"),
            MaxFilesToRead = JsonConfigurationExtractor.GetIntValue(root, "maxFilesToRead", 100),
            ProcessingMode = JsonConfigurationExtractor.GetEnumValue<FileProcessingMode>(root, "processingMode", FileProcessingMode.LeaveUnchanged),
            ProcessedExtension = JsonConfigurationExtractor.GetStringValue(root, "processedExtension", ".processed"),
            BackupFolder = JsonConfigurationExtractor.GetStringValue(root, "backupFolder", string.Empty),

            // File filters (flattened)
            MinFileSize = JsonConfigurationExtractor.GetLongValue(root, "minFileSize", 0),
            MaxFileSize = JsonConfigurationExtractor.GetLongValue(root, "maxFileSize", long.MaxValue),

            // Processing options (flattened)
            EncodeContentToBase64 = JsonConfigurationExtractor.GetBoolValue(root, "encodeContentToBase64", false),

            // Timeout settings (flattened)
            ProcessingTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "processingTimeoutMs", 300000),
            FileReadTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "fileReadTimeoutMs", 60000),

            // Performance options (flattened)
            MaxFilesToProcess = JsonConfigurationExtractor.GetIntValue(root, "maxFilesToProcess", 100),

            // Backup configuration (flattened)
            TimestampFormat = JsonConfigurationExtractor.GetStringValue(root, "timestampFormat", "yyyyMMdd_HHmmss")
        };

        logger.LogInformationWithCorrelation(
            "Configuration extracted from AddressEntity - EntityId: {EntityId}, FolderPath: {FolderPath}, SearchPattern: {SearchPattern}, MaxFiles: {MaxFiles}, ProcessingMode: {ProcessingMode}",
            addressAssignment.EntityId, config.FolderPath, config.SearchPattern, config.MaxFilesToRead, config.ProcessingMode);

        return Task.FromResult(config);
    }

    private async Task ValidateConfigurationAsync(FileReaderConfiguration config, ILogger logger)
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

        // Validate backup folder if needed for backup modes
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

        // Validate processed extension for rename modes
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
    }


    /// <summary>
    /// Coordinated version of file discovery and processing using distributed coordination
    /// </summary>
    private async Task<List<ProcessedActivityData>> DiscoverAndProcessFilesWithCoordinationAsync(
        FileReaderConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var results = new List<ProcessedActivityData>();
        var metricsService = ServiceProvider.GetRequiredService<IFileReaderProcessorMetricsService>();
        var coordinationService = ServiceProvider.GetRequiredService<HybridFileCoordinationService>();
        var batchStartTime = DateTime.UtcNow;

        try
        {
            logger.LogInformationWithCorrelation(
                "Starting coordinated file processing for folder: {FolderPath}", config.FolderPath);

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
                "Coordinated file processing completed. Processed: {ProcessedCount} files in folder: {FolderPath}",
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
                        Result = $"No files assigned to this pod or all files already claimed in folder: {config.FolderPath}",
                        Status = ActivityExecutionStatus.Cancelled,
                        Data = new { },
                        ProcessorName = "FileReaderProcessor",
                        Version = "1.0",
                        ExecutionId = Guid.NewGuid()
                    }
                };
            }

            return results;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Unexpected error during coordinated file processing: {FolderPath}", config.FolderPath);
            throw;
        }
    }

    private async Task<ProcessedActivityData> ProcessSingleFileWithExceptionHandlingAsync(
        string filePath,
        FileReaderConfiguration config,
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
        var metricsService = ServiceProvider.GetRequiredService<IFileReaderProcessorMetricsService>();

        // Start active processing tracking
        metricsService.IncrementActiveProcessing();

        try
        {
            // Create FileInfo object
            var fileInfo = await CreateFileInfoAsync(filePath, logger);

            // Read file content with metrics
            var readStart = DateTime.UtcNow;
            fileInfo.FileContent = await File.ReadAllBytesAsync(fileInfo.FilePath, cancellationToken);
            var readDuration = DateTime.UtcNow - readStart;
            metricsService.RecordFileRead(readDuration.TotalMilliseconds, fileInfo.FileContent.Length, fileExtension);

            // Calculate content hash
            using var sha256 = SHA256.Create();
            var hashBytes = sha256.ComputeHash(fileInfo.FileContent);
            fileInfo.ContentHash = Convert.ToHexString(hashBytes).ToLowerInvariant();

            // Detect MIME type and file type with metrics
            var analysisStart = DateTime.UtcNow;
            fileInfo.DetectedMimeType = DetectMimeType(fileInfo.FileContent, fileInfo.FileExtension);
            fileInfo.FileType = DetermineFileType(fileInfo.DetectedMimeType, fileInfo.FileExtension);
            var analysisDuration = DateTime.UtcNow - analysisStart;
            metricsService.RecordFileAnalysis(analysisDuration.TotalMilliseconds, fileInfo.FileType, fileExtension);

            // Create cache data object using universal factory
            var cacheData = CacheDataFactory.CreateFileCacheDataObject(fileInfo, processorId, orchestratedFlowEntityId, stepId, correlationId);

            // Post-process the file with metrics
            var postProcessStart = DateTime.UtcNow;
            await PostProcessFileAsync(fileInfo.FilePath, config, logger);
            var postProcessDuration = DateTime.UtcNow - postProcessStart;
            metricsService.RecordFilePostProcessing(postProcessDuration.TotalMilliseconds, config.ProcessingMode.ToString(), fileExtension);

            var processingDuration = DateTime.UtcNow - processingStart;

            // Calculate throughput
            var throughputBytesPerSecond = fileInfo.FileContent.Length / (processingDuration.TotalSeconds > 0 ? processingDuration.TotalSeconds : 0.001);

            // Record successful processing metrics
            metricsService.RecordFileProcessingSuccess(
                processingDuration.TotalMilliseconds,
                fileInfo.FileContent.Length,
                throughputBytesPerSecond,
                fileInfo.FileType,
                config.ProcessingMode.ToString());

            // Record overall file processing (original method)
            metricsService.RecordFileProcessed(
                fileInfo.FileType,
                processingDuration.TotalMilliseconds,
                fileInfo.FileSize);

            logger.LogInformationWithCorrelation(
                "Successfully processed file: {FileName}, Size: {FileSize} bytes, Type: {FileType}, Duration: {Duration}ms",
                fileInfo.FileName, fileInfo.FileSize, fileInfo.FileType, processingDuration.TotalMilliseconds);

            return new ProcessedActivityData
            {
                Result = $"File '{fileName}' processed successfully using {config.ProcessingMode} mode",
                Status = ActivityExecutionStatus.Completed,
                Data = cacheData,
                ProcessorName = "FileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (FileNotFoundException ex)
        {
            logger.LogErrorWithCorrelation(ex, "File not found during processing: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("FileNotFound", fileExtension);

            return new ProcessedActivityData
            {
                Result = $"File not found: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "FileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (UnauthorizedAccessException ex)
        {
            logger.LogErrorWithCorrelation(ex, "Access denied to file: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("AccessDenied", fileExtension);

            return new ProcessedActivityData
            {
                Result = $"Access denied to file: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "FileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (IOException ex)
        {
            logger.LogErrorWithCorrelation(ex, "File is in use: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("read", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("FileInUse", fileExtension);

            return new ProcessedActivityData
            {
                Result = $"File is in use: '{fileName}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "FileReaderProcessor",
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
                ProcessorName = "FileReaderProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Unexpected error processing file: {FileName}", fileName);
            metricsService.RecordFileProcessingFailure("process", fileExtension, config.ProcessingMode.ToString());
            metricsService.RecordProcessingError("UnexpectedError", fileExtension);

            return new ProcessedActivityData
            {
                Result = $"Unexpected error processing file '{fileName}': {ex.Message}",
                Status = ActivityExecutionStatus.Failed,
                Data = new { },
                ProcessorName = "FileReaderProcessor",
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

    private Task<ProcessedFileInfo> CreateFileInfoAsync(string filePath, ILogger logger)
    {
        try
        {
            var systemFileInfo = new System.IO.FileInfo(filePath);

            return Task.FromResult(new ProcessedFileInfo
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
            logger.LogErrorWithCorrelation(ex, "Error creating FileInfo: {FilePath}", filePath);
            throw;
        }
    }

    private string DetectMimeType(byte[] fileContent, string fileExtension)
    {
        return MimeTypeDetector.DetectMimeType(fileContent, fileExtension);
    }

    private string DetermineFileType(string mimeType, string fileExtension)
    {
        return FileTypeClassifier.DetermineFileType(mimeType, fileExtension);
    }



    private Task PostProcessFileAsync(
        string filePath,
        FileReaderConfiguration config,
        ILogger logger)
    {
        try
        {
            switch (config.ProcessingMode)
            {
                case FileProcessingMode.LeaveUnchanged:
                    logger.LogDebugWithCorrelation("Left file unchanged: {FilePath}", filePath);
                    break;

                case FileProcessingMode.MarkAsProcessed:
                    var processedPath = filePath + config.ProcessedExtension;
                    File.Move(filePath, processedPath);
                    logger.LogDebugWithCorrelation("Marked as processed: {FilePath} -> {ProcessedPath}",
                        filePath, processedPath);
                    break;

                case FileProcessingMode.Delete:
                    File.Delete(filePath);
                    logger.LogDebugWithCorrelation("Deleted file: {FilePath}", filePath);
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
                    logger.LogDebugWithCorrelation("Backed up and marked as processed: {FilePath}", filePath);
                    break;

                case FileProcessingMode.BackupAndDelete:
                    CopyToBackup(filePath, config, logger);
                    File.Delete(filePath);
                    logger.LogDebugWithCorrelation("Backed up and deleted: {FilePath}", filePath);
                    break;

                default:
                    logger.LogWarningWithCorrelation("Unknown processing mode: {ProcessingMode} for file: {FilePath}",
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
    /// Moves file to backup folder with timestamped naming
    /// </summary>
    private void MoveToBackup(string filePath, FileReaderConfiguration config, ILogger logger)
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
        logger.LogDebugWithCorrelation("Moved file to backup: {FilePath} -> {BackupPath}",
            filePath, backupPath);
    }

    /// <summary>
    /// Copies file to backup folder with timestamped naming
    /// </summary>
    private void CopyToBackup(string filePath, FileReaderConfiguration config, ILogger logger)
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
        logger.LogInformationWithCorrelation("Created backup copy: {FilePath} -> {BackupPath}",
            filePath, backupPath);
    }
}
