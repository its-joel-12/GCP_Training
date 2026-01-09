package com.pubsub.streaming;

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import org.apache.beam.runners.dataflow.DataflowRunner;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.joda.time.Duration;
import org.joda.time.Instant;

import java.util.Arrays;

public class PubSubStreamingPipeline {

    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory
                .fromArgs(args).withValidation()
                .as(DataflowPipelineOptions.class);

        options.setRunner(DataflowRunner.class);
        options.as(StreamingOptions.class).setStreaming(true);
        options.setJobName("messages-streaming-job");

        Pipeline pipeline = Pipeline.create(options);

        pipeline
                .apply("ReadFromPubSub", PubsubIO.readStrings()
                        .fromSubscription("projects/rising-waters-455508-u9/subscriptions/messages-sub"))

                // Apply Fixed Windowing of 1 minute
                .apply("ApplyWindowing", Window.into(FixedWindows.of(Duration.standardMinutes(1))))

                // Transform data
                .apply("ParseJson", ParDo.of(new DoFn<String, TableRow>() {
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        String json = c.element();
                        // Parse your JSON and map to TableRow
                        TableRow row = new TableRow()
                                .set("message", json)
                                .set("timestamp", Instant.now().toString());
                        c.output(row);
                    }
                }))

                // Sink to BigQuery
                .apply("WriteToBigQuery", BigQueryIO.writeTableRows()
                        .to("rising-waters-455508-u9:week3_day3.message_table")
                        .withSchema(new TableSchema().setFields(Arrays.asList(
                                new TableFieldSchema().setName("message").setType("STRING"),
                                new TableFieldSchema().setName("timestamp").setType("TIMESTAMP")
                        )))
                        .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                        .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

        pipeline.run();
    }
}

