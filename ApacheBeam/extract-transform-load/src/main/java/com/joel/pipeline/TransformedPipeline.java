package com.joel.pipeline;

import com.google.api.services.bigquery.model.TableRow;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

public class TransformedPipeline {

    public interface MyPipelineOptions  extends DataflowPipelineOptions  {
        @Description("Path to the input file in GCS")
        @Default.String("gs://rising-waters-1/products-10000.csv")
        String getInputFile();
        void setInputFile(String value);

        @Description("Output BigQuery table in the format project:dataset.table")
        @Default.String("rising-waters-455508-u9:week3_day2.products")
        String getOutputTable();
        void setOutputTable(String value);
    }

    static class TransformFn extends DoFn<String, TableRow> {
        @ProcessElement
        public void processElement(@Element String line, OutputReceiver<TableRow> out) {
            if (line.startsWith("Index")) return; // skip header

            String[] fields = line.split(",", -1); // include empty strings

            if (fields.length >= 6) {
                try {
                    TableRow row = new TableRow()
                            .set("Index", Integer.parseInt(fields[0].trim()))
                            .set("Name", fields[1].trim())
                            .set("Description", fields[2].trim())
                            .set("Brand", fields[3].trim().toUpperCase())
                            .set("Category", fields[4].trim())
                            .set("Price", Double.parseDouble(fields[5].trim()));
                    out.output(row);
                } catch (Exception e) {
                    // Log or skip row if parsing fails
                }
            }
        }
    }

    public static void main(String[] args) {
        MyPipelineOptions  options = PipelineOptionsFactory.fromArgs(args)
                .withValidation()
                .as(MyPipelineOptions .class);

        options.setRunner(org.apache.beam.runners.dataflow.DataflowRunner.class);
        options.setProject("rising-waters-455508-u9");
//        options.setRegion("us-central1");
        options.setJobName("csv-transform-to-bigquery");
        options.setTempLocation("gs://rising-waters-1/temp");
        options.setStagingLocation("gs://rising-waters-1/staging");

        String inputFile = options.getInputFile();
        String outputTable = options.getOutputTable();

        Pipeline pipeline = Pipeline.create(options);

        pipeline
                .apply("ReadCSV", TextIO.read().from("gs://rising-waters-1/products-10000.csv"))
                .apply("TransformRecords", ParDo.of(new TransformFn()))
                .apply("WriteToBigQuery", BigQueryIO.writeTableRows()
                        .to("rising-waters-455508-u9:week3_day2.products")
                        .withSchema(
                                new com.google.api.services.bigquery.model.TableSchema().setFields(java.util.Arrays.asList(
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Index").setType("INTEGER"),
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Name").setType("STRING"),
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Description").setType("STRING"),
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Brand").setType("STRING"),
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Category").setType("STRING"),
                                        new com.google.api.services.bigquery.model.TableFieldSchema().setName("Price").setType("FLOAT")
                                ))
                        )
                        .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                        .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_TRUNCATE)
                );

        PipelineResult result = pipeline.run();
        try {
            result.getState();
            result.waitUntilFinish();
        } catch (UnsupportedOperationException e) {
            // do nothing
        } catch (Exception e) {
            e.printStackTrace();
        }
//        pipeline.run().waitUntilFinish();
    }
}
