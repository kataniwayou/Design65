using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Processor.CompressedFileWriter.Models;
using Processor.CompressedFileWriter.Services;
using Shared.Correlation;
using Shared.Models;
using Shared.Processor.Application;
using Shared.Processor.Models;
using Shared.Processor.Utilities;

namespace Processor.CompressedFileWriter;

/// <summary>
/// CompressedFileWriter processor application that writes extracted files from compressed archives to disk
/// Processes cache data from CompressedFileReaderProcessor containing compressed file metadata and extracted files
/// </summary>
public class CompressedFileWriterProcessorApplication : BaseProcessorApplication
{
    /// <summary>
    /// Configure processor-specific services
    /// </summary>
    protected override void ConfigureServices(IServiceCollection services, IConfiguration configuration)
    {
        // Call base implementation
        base.ConfigureServices(services, configuration);

        // Register processor-specific services
        services.AddSingleton<ICompressedFileWriterProcessorMetricsService, CompressedFileWriterProcessorMetricsService>();
    }

    /// <summary>
    /// Concrete implementation of the activity processing logic for compressed file writing
    /// This is where the specific compressed file writing business logic is implemented
    /// </summary>
    protected override async Task<IEnumerable<ProcessedActivityData>> ProcessActivityDataAsync(
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        List<AssignmentModel> entities,
        string inputData, // Contains cacheData from CompressedFileReaderProcessor
        Guid correlationId,
        CancellationToken cancellationToken = default)
    {
        var logger = ServiceProvider.GetRequiredService<ILogger<CompressedFileWriterProcessorApplication>>();
        var processingStart = DateTime.UtcNow;
        
        logger.LogInformationWithCorrelation(
            "Starting compressed file writing process - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
            processorId, stepId, executionId);
        
        try
        {
            // 1. Extract configuration from AddressEntity
            var config = await ExtractConfigurationFromAddressEntityAsync(entities, logger);
            
            // 2. Validate configuration
            await ValidateConfigurationAsync(config, logger);
            
            // 3. Parse input data (compressed file cache data from CompressedFileReaderProcessor)
            var cacheData = await ParseInputCacheDataAsync(inputData, logger);

            // 4. Process and write all extracted files from the compressed archive
            var result = await ProcessCompressedFileCacheDataWithExceptionHandlingAsync(
                cacheData, config, processorId, orchestratedFlowEntityId, stepId,
                executionId, correlationId, logger, cancellationToken);

            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogInformationWithCorrelation(
                "Completed compressed file writing process in {Duration}ms - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
                processingDuration.TotalMilliseconds, processorId, stepId, executionId);

            return new[] { result };
        }
        catch (Exception ex)
        {
            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogErrorWithCorrelation(ex,
                "Error in compressed file writing process after {Duration}ms - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
                processingDuration.TotalMilliseconds, processorId, stepId, executionId);

            // Return error result
            return new[]
            {
                new ProcessedActivityData
                {
                    Result = $"Error processing compressed file cache data: {ex.Message}",
                    Status = ActivityExecutionStatus.Failed,
                    Data = new { }, // No cache data output for CompressedFileWriter
                    ProcessorName = "CompressedFileWriterProcessor",
                    Version = "1.0",
                    ExecutionId = Guid.NewGuid()
                }
            };
        }
    }

    /// <summary>
    /// Extract configuration from AddressEntity
    /// </summary>
    private async Task<CompressedFileWriterConfiguration> ExtractConfigurationFromAddressEntityAsync(List<AssignmentModel> entities, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Extracting configuration from {EntityCount} entities", entities.Count);

        // Find the AddressAssignmentModel (should be the first one based on processor patterns)
        var addressAssignment = entities.OfType<AddressAssignmentModel>().FirstOrDefault();
        if (addressAssignment == null)
        {
            throw new InvalidOperationException("No AddressAssignmentModel found in entities collection");
        }

        var addressModel = addressAssignment.Address;
        logger.LogDebugWithCorrelation("Found AddressAssignmentModel - ConnectionString: {ConnectionString}",
            addressModel.ConnectionString);

        // Parse the Payload JSON if it exists
        JsonElement root = default;
        if (!string.IsNullOrEmpty(addressModel.Payload))
        {
            try
            {
                root = JsonSerializer.Deserialize<JsonElement>(addressModel.Payload);
                logger.LogDebugWithCorrelation("Successfully parsed Payload JSON");
            }
            catch (JsonException ex)
            {
                logger.LogWarningWithCorrelation(ex, "Failed to parse Payload JSON, using defaults");
            }
        }

        // Extract configuration using shared utilities
        var config = new CompressedFileWriterConfiguration
        {
            // From ConnectionString
            OutputFolderPath = addressModel.ConnectionString,

            // From Payload JSON using shared utilities
            ProcessingMode = JsonConfigurationExtractor.GetEnumValue<FileProcessingMode>(root, "processingMode", FileProcessingMode.LeaveUnchanged),
            ProcessedExtension = JsonConfigurationExtractor.GetStringValue(root, "processedExtension", ".written"),
            BackupFolder = JsonConfigurationExtractor.GetStringValue(root, "backupFolder", string.Empty),
            MinContentSize = JsonConfigurationExtractor.GetLongValue(root, "minContentSize", 0),
            MaxContentSize = JsonConfigurationExtractor.GetLongValue(root, "maxContentSize", long.MaxValue),
            OverwriteExistingFiles = JsonConfigurationExtractor.GetBoolValue(root, "overwriteExistingFiles", false),
            CreateDirectoryStructure = JsonConfigurationExtractor.GetBoolValue(root, "createDirectoryStructure", true),
            DecodeContentFromBase64 = JsonConfigurationExtractor.GetBoolValue(root, "decodeContentFromBase64", true),

            ProcessingTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "processingTimeoutMs", 300000),
            FileWriteTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "fileWriteTimeoutMs", 60000),
            TimestampFormat = JsonConfigurationExtractor.GetStringValue(root, "timestampFormat", "yyyyMMdd_HHmmss"),
            IncludeTimestampInFileName = JsonConfigurationExtractor.GetBoolValue(root, "includeTimestampInFileName", false)
        };

        logger.LogInformationWithCorrelation(
            "Extracted configuration - OutputFolder: {OutputFolder}, ProcessingMode: {ProcessingMode}",
            config.OutputFolderPath, config.ProcessingMode);

        return await Task.FromResult(config);
    }

    /// <summary>
    /// Validate the extracted configuration
    /// </summary>
    private async Task ValidateConfigurationAsync(CompressedFileWriterConfiguration config, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Validating configuration");

        if (string.IsNullOrWhiteSpace(config.OutputFolderPath))
        {
            throw new InvalidOperationException("OutputFolderPath cannot be empty");
        }

        // Configuration validation - basic checks only

        // Validate backup folder if needed for backup modes (aligned with other processors)
        var backupModes = new[]
        {
            FileProcessingMode.MoveToBackup,
            FileProcessingMode.CopyToBackup,
            FileProcessingMode.BackupAndMarkProcessed,
            FileProcessingMode.BackupAndDelete
        };

        if (backupModes.Contains(config.ProcessingMode) && string.IsNullOrWhiteSpace(config.BackupFolder))
        {
            throw new InvalidOperationException($"BackupFolder is required for processing mode: {config.ProcessingMode}");
        }

        // Validate timeout values
        if (config.ProcessingTimeoutMs <= 0)
        {
            throw new InvalidOperationException("ProcessingTimeoutMs must be greater than 0");
        }

        if (config.FileWriteTimeoutMs <= 0)
        {
            throw new InvalidOperationException("FileWriteTimeoutMs must be greater than 0");
        }

        logger.LogDebugWithCorrelation("Configuration validation completed successfully");
        await Task.CompletedTask;
    }

    /// <summary>
    /// Parse input data containing compressed file cache data from CompressedFileReaderProcessor
    /// </summary>
    private async Task<object> ParseInputCacheDataAsync(string inputData, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Parsing input compressed file cache data");

        if (string.IsNullOrWhiteSpace(inputData))
        {
            throw new InvalidOperationException("Input data is empty - CompressedFileWriter expects cache data from CompressedFileReaderProcessor");
        }

        try
        {
            // Parse as single JSON object (CompressedFileWriter processes one compressed file cache data at a time)
            var jsonElement = JsonSerializer.Deserialize<JsonElement>(inputData);

            logger.LogInformationWithCorrelation("Successfully parsed compressed file cache data item");
            return await Task.FromResult(jsonElement);
        }
        catch (JsonException ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to parse input cache data as JSON");
            throw new InvalidOperationException("Invalid JSON format in input data", ex);
        }
    }

    /// <summary>
    /// Process compressed file cache data with exception handling
    /// </summary>
    private async Task<ProcessedActivityData> ProcessCompressedFileCacheDataWithExceptionHandlingAsync(
        object cacheDataItem,
        CompressedFileWriterConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileWriterProcessorMetricsService>();
        var processingStart = DateTime.UtcNow;

        try
        {
            metricsService.IncrementActiveWriting();

            var result = await ProcessCompressedFileCacheDataAsync(
                cacheDataItem, config, processorId, orchestratedFlowEntityId, stepId,
                executionId, correlationId, logger, cancellationToken);

            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogDebugWithCorrelation(
                "Successfully processed compressed file cache data item in {Duration}ms",
                processingDuration.TotalMilliseconds);

            return result;
        }
        catch (Exception ex)
        {
            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogErrorWithCorrelation(ex,
                "Error processing compressed file cache data item after {Duration}ms",
                processingDuration.TotalMilliseconds);

            metricsService.RecordArchiveProcessingError("ProcessingError", "unknown");

            // Return error result
            return new ProcessedActivityData
            {
                Result = $"Error processing compressed file cache data: {ex.Message}",
                Status = ActivityExecutionStatus.Failed,
                Data = new { }, // No cache data output for CompressedFileWriter
                ProcessorName = "CompressedFileWriterProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        finally
        {
            metricsService.DecrementActiveWriting();
        }
    }

    /// <summary>
    /// Process compressed file cache data and write all extracted files
    /// </summary>
    private async Task<ProcessedActivityData> ProcessCompressedFileCacheDataAsync(
        object cacheDataItem,
        CompressedFileWriterConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileWriterProcessorMetricsService>();
        var processingStart = DateTime.UtcNow;

        // Parse compressed file cache data structure
        var cacheData = ParseCompressedFileCacheDataStructure(cacheDataItem, logger);

        // Extract original compressed file and extracted files using universal structure
        var originalFile = CacheDataExtractor.ExtractOriginalFileFromCompressedCacheData(cacheData);
        var extractedFiles = CacheDataExtractor.ExtractExtractedFilesFromCompressedCacheData(cacheData);

        logger.LogInformationWithCorrelation(
            "Processing compressed file cache data - Archive: {ArchiveName}, Type: {ArchiveType}, ExtractedFiles: {FileCount}",
            originalFile.FileName,
            originalFile.FileType,
            extractedFiles.Count);

        // Write original compressed file (same approach as FileWriterProcessor)
        var result = await WriteOriginalCompressedFileAsync(
            originalFile, config, processorId, orchestratedFlowEntityId,
            stepId, executionId, correlationId, logger, cancellationToken);

        var writtenFiles = new List<object> { result };
        var totalBytesWritten = (long)(result.GetType().GetProperty("fileSize")?.GetValue(result) ?? 0L);
        var filesProcessed = 1;

        var processingDuration = DateTime.UtcNow - processingStart;

        // Record archive processing metrics
        var archiveType = originalFile.FileType ?? "unknown";
        metricsService.RecordArchiveProcessing(processingDuration.TotalMilliseconds, writtenFiles.Count, archiveType);
        metricsService.RecordThroughput(totalBytesWritten, processingDuration.TotalMilliseconds);

        logger.LogInformationWithCorrelation(
            "Successfully processed compressed file cache data - Archive: {ArchiveName}, WrittenFiles: {WrittenCount}/{ProcessedCount}, Duration: {Duration}ms, Throughput: {Throughput:F2} MB/s",
            originalFile.FileName,
            writtenFiles.Count, filesProcessed, processingDuration.TotalMilliseconds,
            totalBytesWritten > 0 ? (totalBytesWritten / (1024.0 * 1024.0)) / (processingDuration.TotalMilliseconds / 1000.0) : 0);

        // Return success result (CompressedFileWriter doesn't produce cache data output)
        return new ProcessedActivityData
        {
            Result = $"Successfully wrote {writtenFiles.Count} files from compressed archive",
            Status = ActivityExecutionStatus.Completed,
            Data = new { }, // No cache data output for CompressedFileWriter
            ProcessorName = "CompressedFileWriterProcessor",
            Version = "1.0",
            ExecutionId = executionId
        };
    }

    /// <summary>
    /// Write original compressed file (same approach as FileWriterProcessor)
    /// </summary>
    private async Task<object> WriteOriginalCompressedFileAsync(
        ProcessedFileInfo originalFile,
        CompressedFileWriterConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileWriterProcessorMetricsService>();
        var processingStart = DateTime.UtcNow;

        try
        {
            // Use the original file directly (already extracted using universal structure)
            var fileInfo = originalFile;

            // Generate output file path
            var outputFilePath = GenerateOutputFilePath(fileInfo, config, logger);

            // Ensure output directory exists
            var outputDirectory = Path.GetDirectoryName(outputFilePath);
            if (!string.IsNullOrEmpty(outputDirectory) && !Directory.Exists(outputDirectory))
            {
                if (config.CreateDirectoryStructure)
                {
                    Directory.CreateDirectory(outputDirectory);
                    logger.LogDebugWithCorrelation("Created output directory: {Directory}", outputDirectory);
                }
                else
                {
                    throw new InvalidOperationException($"Output directory does not exist and CreateDirectoryStructure is disabled: {outputDirectory}");
                }
            }

            // Write the file (same pattern as FileWriterProcessor)
            var writeStart = DateTime.UtcNow;
            await WriteFileAsync(outputFilePath, fileInfo, config, logger, cancellationToken);
            var writeDuration = DateTime.UtcNow - writeStart;
            metricsService.RecordExtractedFileWrite(writeDuration.TotalMilliseconds, fileInfo.FileContent.Length, fileInfo.FileExtension, fileInfo.FileType);

            // Validate written file
            await ValidateWrittenFileAsync(outputFilePath, fileInfo, logger);

            // Post-process the file
            var postProcessStart = DateTime.UtcNow;
            await PostProcessFileAsync(outputFilePath, config, logger);
            var postProcessDuration = DateTime.UtcNow - postProcessStart;
            metricsService.RecordFilePostProcessing(postProcessDuration.TotalMilliseconds, config.ProcessingMode.ToString(), fileInfo.FileExtension);

            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogInformationWithCorrelation(
                "Successfully wrote compressed file - Path: {FilePath}, Size: {Size} bytes, Duration: {Duration}ms",
                outputFilePath, fileInfo.FileContent.Length, processingDuration.TotalMilliseconds);

            // Return file information (same pattern as FileWriterProcessor)
            return new
            {
                fileName = Path.GetFileName(outputFilePath),
                filePath = outputFilePath,
                fileSize = fileInfo.FileContent.Length,
                fileType = fileInfo.FileType,
                fileExtension = fileInfo.FileExtension,
                writtenAt = DateTime.UtcNow
            };
        }
        catch (Exception ex)
        {
            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogErrorWithCorrelation(ex, "Failed to write compressed file after {Duration}ms", processingDuration.TotalMilliseconds);
            metricsService.RecordWritingError("FileWriteError", originalFile.FileType ?? "unknown");
            throw;
        }
    }



    /// <summary>
    /// Generate output file path (same pattern as FileWriterProcessor)
    /// </summary>
    private string GenerateOutputFilePath(ProcessedFileInfo fileInfo, CompressedFileWriterConfiguration config, ILogger logger)
    {
        try
        {
            var outputFolder = config.OutputFolderPath;
            var fileName = fileInfo.FileName;

            // Add timestamp if configured
            if (config.IncludeTimestampInFileName)
            {
                var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
                var nameWithoutExt = Path.GetFileNameWithoutExtension(fileName);
                var extension = Path.GetExtension(fileName);
                fileName = $"{nameWithoutExt}_{timestamp}{extension}";
            }

            var outputPath = Path.Combine(outputFolder, fileName);
            outputPath = Path.GetFullPath(outputPath);

            logger.LogDebugWithCorrelation("Generated output file path: {OutputPath}", outputPath);
            return outputPath;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to generate output file path");
            throw new InvalidOperationException("Failed to generate output file path", ex);
        }
    }

    /// <summary>
    /// Write file content to disk (same pattern as FileWriterProcessor)
    /// </summary>
    private async Task WriteFileAsync(string filePath, ProcessedFileInfo fileInfo, CompressedFileWriterConfiguration config, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cts.CancelAfter(TimeSpan.FromMilliseconds(config.FileWriteTimeoutMs));

            await File.WriteAllBytesAsync(filePath, fileInfo.FileContent, cts.Token);

            // Preserve original metadata (same pattern as FileWriterProcessor)
            var fileInfo_system = new FileInfo(filePath);
            fileInfo_system.CreationTime = fileInfo.CreatedDate;
            fileInfo_system.LastWriteTime = fileInfo.ModifiedDate;

            logger.LogDebugWithCorrelation(
                "Successfully wrote file - Path: {FilePath}, Size: {Size} bytes",
                filePath, fileInfo.FileContent.Length);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger.LogWarningWithCorrelation("File write operation was cancelled - Path: {FilePath}", filePath);
            throw;
        }
        catch (OperationCanceledException)
        {
            logger.LogErrorWithCorrelation("File write operation timed out after {Timeout}ms - Path: {FilePath}",
                config.FileWriteTimeoutMs, filePath);
            throw new TimeoutException($"File write operation timed out after {config.FileWriteTimeoutMs}ms");
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to write file - Path: {FilePath}", filePath);
            throw;
        }
    }

    /// <summary>
    /// Validate written file (same pattern as FileWriterProcessor)
    /// </summary>
    private async Task ValidateWrittenFileAsync(string filePath, ProcessedFileInfo originalFileInfo, ILogger logger)
    {
        try
        {
            if (!File.Exists(filePath))
            {
                throw new InvalidOperationException($"Written file does not exist: {filePath}");
            }

            var writtenFileInfo = new FileInfo(filePath);
            if (writtenFileInfo.Length != originalFileInfo.FileContent.Length)
            {
                throw new InvalidOperationException($"Written file size mismatch - Expected: {originalFileInfo.FileContent.Length}, Actual: {writtenFileInfo.Length}");
            }

            logger.LogDebugWithCorrelation("File validation successful - Path: {FilePath}", filePath);
            await Task.CompletedTask;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "File validation failed - Path: {FilePath}", filePath);
            throw;
        }
    }

    /// <summary>
    /// Parse compressed file cache data structure
    /// </summary>
    private Dictionary<string, object> ParseCompressedFileCacheDataStructure(object cacheDataItem, ILogger logger)
    {
        try
        {
            var jsonElement = (JsonElement)cacheDataItem;
            var cacheData = JsonSerializer.Deserialize<Dictionary<string, object>>(jsonElement.GetRawText());

            if (cacheData == null)
            {
                throw new InvalidOperationException("Cache data is null");
            }

            logger.LogDebugWithCorrelation("Successfully parsed compressed file cache data structure");
            return cacheData;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to parse compressed file cache data structure");
            throw new InvalidOperationException("Invalid compressed file cache data structure", ex);
        }
    }



    /// <summary>
    /// Process a single extracted file and write it to disk
    /// </summary>
    private async Task<object?> ProcessSingleExtractedFileAsync(
        Dictionary<string, object> extractedFile,
        Dictionary<string, object> compressedFileMetadata,
        CompressedFileWriterConfiguration config,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<ICompressedFileWriterProcessorMetricsService>();

        try
        {
            // Extract file information from extracted file data
            var fileInfo = ExtractFileInfoFromExtractedFile(extractedFile, config, logger);

            // Validate file size constraints
            if (fileInfo.FileContent.Length < config.MinContentSize)
            {
                logger.LogDebugWithCorrelation("Skipping file due to size constraint - File: {FileName}, Size: {Size} < Min: {MinSize}",
                    fileInfo.FileName, fileInfo.FileContent.Length, config.MinContentSize);
                return null;
            }

            if (fileInfo.FileContent.Length > config.MaxContentSize)
            {
                logger.LogWarningWithCorrelation("Skipping file due to size constraint - File: {FileName}, Size: {Size} > Max: {MaxSize}",
                    fileInfo.FileName, fileInfo.FileContent.Length, config.MaxContentSize);
                return null;
            }

            // No file size limits for compressed file writing

            // Generate output file path
            var outputFilePath = GenerateOutputFilePath(fileInfo, compressedFileMetadata, config, logger);

            // Ensure output directory exists
            var outputDirectory = Path.GetDirectoryName(outputFilePath);
            if (!string.IsNullOrEmpty(outputDirectory) && !Directory.Exists(outputDirectory))
            {
                if (config.CreateDirectoryStructure)
                {
                    Directory.CreateDirectory(outputDirectory);
                    logger.LogDebugWithCorrelation("Created output directory: {Directory}", outputDirectory);
                }
                else
                {
                    throw new InvalidOperationException($"Output directory does not exist and CreateDirectoryStructure is disabled: {outputDirectory}");
                }
            }

            // Check if file already exists
            if (File.Exists(outputFilePath) && !config.OverwriteExistingFiles)
            {
                logger.LogWarningWithCorrelation("Skipping existing file - File: {FilePath}, OverwriteExistingFiles: {Overwrite}",
                    outputFilePath, config.OverwriteExistingFiles);
                return null;
            }

            // Write the file
            var writeStart = DateTime.UtcNow;
            await WriteFileAsync(outputFilePath, fileInfo, config, logger, cancellationToken);
            var writeDuration = DateTime.UtcNow - writeStart;

            // Record metrics
            var archiveType = compressedFileMetadata.GetValueOrDefault("archiveType", "unknown")?.ToString() ?? "unknown";
            metricsService.RecordExtractedFileWrite(writeDuration.TotalMilliseconds, fileInfo.FileContent.Length, fileInfo.FileType, archiveType);

            // Always validate written file
            await ValidateWrittenFileAsync(outputFilePath, fileInfo, logger);

            // Post-process the file
            var postProcessStart = DateTime.UtcNow;
            await PostProcessFileAsync(outputFilePath, config, logger);
            var postProcessDuration = DateTime.UtcNow - postProcessStart;
            metricsService.RecordFilePostProcessing(postProcessDuration.TotalMilliseconds, config.ProcessingMode.ToString(), fileInfo.FileExtension);

            logger.LogInformationWithCorrelation(
                "Successfully wrote extracted file - File: {FileName}, Path: {FilePath}, Size: {Size} bytes, Type: {Type}",
                fileInfo.FileName, outputFilePath, fileInfo.FileContent.Length, fileInfo.FileType);

            // Return written file information
            return new
            {
                fileName = fileInfo.FileName,
                filePath = outputFilePath,
                fileSize = fileInfo.FileContent.Length,
                fileType = fileInfo.FileType,
                fileExtension = fileInfo.FileExtension,
                writtenAt = DateTime.UtcNow
            };
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to process extracted file");
            metricsService.RecordWritingError("ExtractedFileWriteError", "unknown");
            throw;
        }
    }

    /// <summary>
    /// Extract file information from extracted file data
    /// </summary>
    private ProcessedFileInfo ExtractFileInfoFromExtractedFile(Dictionary<string, object> extractedFile, CompressedFileWriterConfiguration config, ILogger logger)
    {
        try
        {
            // Extract extracted file metadata (from CompressedFileReaderProcessor output structure)
            var extractedFileMetadata = ExtractNestedObject(extractedFile, "extractedFileMetadata");
            var fileContent = ExtractNestedObject(extractedFile, "fileContent");

            // Extract file metadata properties
            var fileName = ExtractStringProperty(extractedFileMetadata, "fileName");
            var virtualPath = ExtractStringProperty(extractedFileMetadata, "virtualPath", fileName);
            var fileSize = ExtractLongProperty(extractedFileMetadata, "fileSize");
            var createdDate = ExtractDateTimeProperty(extractedFileMetadata, "createdDate");
            var modifiedDate = ExtractDateTimeProperty(extractedFileMetadata, "modifiedDate");
            var fileExtension = ExtractStringProperty(extractedFileMetadata, "fileExtension", "");
            var detectedMimeType = ExtractStringProperty(extractedFileMetadata, "detectedMimeType", "");
            var fileType = ExtractStringProperty(extractedFileMetadata, "fileType", "");
            var contentHash = ExtractStringProperty(extractedFileMetadata, "contentHash", "");

            // Extract file content
            var contentBase64 = ExtractStringProperty(fileContent, "contentBase64");
            var isBase64Encoded = ExtractBoolProperty(fileContent, "isBase64Encoded", false);

            // Decode content if needed
            byte[] fileContentBytes;
            if (config.DecodeContentFromBase64 && isBase64Encoded && !string.IsNullOrEmpty(contentBase64))
            {
                try
                {
                    fileContentBytes = Convert.FromBase64String(contentBase64);
                    logger.LogDebugWithCorrelation("Decoded Base64 content for file: {FileName}", fileName);
                }
                catch (FormatException ex)
                {
                    logger.LogWarningWithCorrelation(ex, "Failed to decode Base64 content for file: {FileName}, using raw content", fileName);
                    fileContentBytes = System.Text.Encoding.UTF8.GetBytes(contentBase64);
                }
            }
            else
            {
                fileContentBytes = System.Text.Encoding.UTF8.GetBytes(contentBase64);
            }

            // Create ProcessedFileInfo
            var fileInfo = new ProcessedFileInfo
            {
                FileName = fileName,
                FilePath = virtualPath,
                FileSize = fileContentBytes.Length,
                CreatedDate = createdDate,
                ModifiedDate = modifiedDate,
                FileExtension = fileExtension,
                DetectedMimeType = detectedMimeType,
                FileType = fileType,
                ContentHash = contentHash,
                FileContent = fileContentBytes
            };

            logger.LogDebugWithCorrelation(
                "Extracted file info - File: {FileName}, Size: {Size} bytes, Type: {Type}",
                fileInfo.FileName, fileInfo.FileSize, fileInfo.FileType);

            return fileInfo;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to extract file information from extracted file data");
            throw new InvalidOperationException("Invalid extracted file data structure", ex);
        }
    }

    /// <summary>
    /// Generate output file path based on configuration
    /// </summary>
    private string GenerateOutputFilePath(ProcessedFileInfo fileInfo, Dictionary<string, object> compressedFileMetadata, CompressedFileWriterConfiguration config, ILogger logger)
    {
        try
        {
            var outputFolder = config.OutputFolderPath;
            var fileName = fileInfo.FileName;

            // Simple file path generation (no archive structure preservation for compressed file writing)
            var outputPath = Path.Combine(outputFolder, fileName);

            // Normalize path separators
            outputPath = Path.GetFullPath(outputPath);

            logger.LogDebugWithCorrelation(
                "Generated output path - Original: {OriginalPath}, Generated: {OutputPath}, PreserveStructure: {PreserveStructure}",
                fileInfo.FilePath, outputPath, config.PreserveArchiveStructure);

            return outputPath;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to generate output file path");
            throw new InvalidOperationException("Failed to generate output file path", ex);
        }
    }


    /// <summary>
    /// Post-process the written file based on configuration
    /// </summary>
    private Task PostProcessFileAsync(string filePath, CompressedFileWriterConfiguration config, ILogger logger)
    {
        try
        {
            switch (config.ProcessingMode)
            {
                case FileProcessingMode.LeaveUnchanged:
                    // Do nothing
                    break;

                case FileProcessingMode.MarkAsProcessed:
                    MarkFileAsProcessed(filePath, config.ProcessedExtension, logger);
                    break;

                case FileProcessingMode.CopyToBackup:
                    CopyToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.MoveToBackup:
                    MoveToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.BackupAndMarkProcessed:
                    CopyToBackup(filePath, config, logger);
                    MarkFileAsProcessed(filePath, config.ProcessedExtension, logger);
                    break;

                case FileProcessingMode.BackupAndDelete:
                    CopyToBackup(filePath, config, logger);
                    File.Delete(filePath);
                    logger.LogDebugWithCorrelation("Deleted file after backup: {FilePath}", filePath);
                    break;

                default:
                    logger.LogWarningWithCorrelation("Unknown processing mode: {ProcessingMode}", config.ProcessingMode);
                    break;
            }

            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to post-process file: {FilePath}", filePath);
            throw;
        }
    }

    /// <summary>
    /// Mark file as processed by adding extension
    /// </summary>
    private void MarkFileAsProcessed(string filePath, string processedExtension, ILogger logger)
    {
        var processedPath = filePath + processedExtension;
        File.Move(filePath, processedPath);
        logger.LogDebugWithCorrelation("Marked as processed: {FilePath} -> {ProcessedPath}", filePath, processedPath);
    }

    /// <summary>
    /// Copy file to backup location
    /// </summary>
    private void CopyToBackup(string filePath, CompressedFileWriterConfiguration config, ILogger logger)
    {
        var fileName = Path.GetFileName(filePath);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{timestamp}_{fileName}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Ensure backup directory exists
        Directory.CreateDirectory(config.BackupFolder);

        File.Copy(filePath, backupPath, overwrite: true);
        logger.LogDebugWithCorrelation("Copied to backup: {FilePath} -> {BackupPath}", filePath, backupPath);
    }

    /// <summary>
    /// Move file to backup location
    /// </summary>
    private void MoveToBackup(string filePath, CompressedFileWriterConfiguration config, ILogger logger)
    {
        var fileName = Path.GetFileName(filePath);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{timestamp}_{fileName}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Ensure backup directory exists
        Directory.CreateDirectory(config.BackupFolder);

        File.Move(filePath, backupPath);
        logger.LogDebugWithCorrelation("Moved to backup: {FilePath} -> {BackupPath}", filePath, backupPath);
    }

    // ========================================
    // UTILITY METHODS (from FileWriter pattern)
    // ========================================

    private Dictionary<string, object> ExtractNestedObject(Dictionary<string, object> parent, string key)
    {
        if (!parent.TryGetValue(key, out var value))
        {
            throw new InvalidOperationException($"Key '{key}' not found in parent object");
        }

        var json = JsonSerializer.Serialize(value);
        var result = JsonSerializer.Deserialize<Dictionary<string, object>>(json);

        if (result == null)
        {
            throw new InvalidOperationException($"Failed to deserialize nested object for key '{key}'");
        }

        return result;
    }

    private string ExtractStringProperty(Dictionary<string, object> obj, string key, string defaultValue = "")
    {
        if (!obj.TryGetValue(key, out var value))
        {
            return defaultValue;
        }

        return value?.ToString() ?? defaultValue;
    }

    private long ExtractLongProperty(Dictionary<string, object> obj, string key, long defaultValue = 0)
    {
        if (!obj.TryGetValue(key, out var value))
        {
            return defaultValue;
        }

        if (value is JsonElement jsonElement)
        {
            return jsonElement.ValueKind switch
            {
                JsonValueKind.Number => jsonElement.GetInt64(),
                JsonValueKind.String when long.TryParse(jsonElement.GetString(), out var parsed) => parsed,
                _ => defaultValue
            };
        }

        return value switch
        {
            long longValue => longValue,
            int intValue => intValue,
            string stringValue when long.TryParse(stringValue, out var parsed) => parsed,
            _ => defaultValue
        };
    }

    private bool ExtractBoolProperty(Dictionary<string, object> obj, string key, bool defaultValue = false)
    {
        if (!obj.TryGetValue(key, out var value))
        {
            return defaultValue;
        }

        if (value is JsonElement jsonElement)
        {
            return jsonElement.ValueKind switch
            {
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                JsonValueKind.String when bool.TryParse(jsonElement.GetString(), out var parsed) => parsed,
                _ => defaultValue
            };
        }

        return value switch
        {
            bool boolValue => boolValue,
            string stringValue when bool.TryParse(stringValue, out var parsed) => parsed,
            _ => defaultValue
        };
    }

    private DateTime ExtractDateTimeProperty(Dictionary<string, object> obj, string key, DateTime? defaultValue = null)
    {
        if (!obj.TryGetValue(key, out var value))
        {
            return defaultValue ?? DateTime.UtcNow;
        }

        if (value is JsonElement jsonElement)
        {
            return jsonElement.ValueKind switch
            {
                JsonValueKind.String when DateTime.TryParse(jsonElement.GetString(), out var parsed) => parsed,
                _ => defaultValue ?? DateTime.UtcNow
            };
        }

        return value switch
        {
            DateTime dateTimeValue => dateTimeValue,
            string stringValue when DateTime.TryParse(stringValue, out var parsed) => parsed,
            _ => defaultValue ?? DateTime.UtcNow
        };
    }







}
