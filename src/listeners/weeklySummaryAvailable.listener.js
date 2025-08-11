const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-weeklySummaryAvailable-group`,
});

const weeklySummaryAvailableListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "weeklySummaryService.weeklySummary.created",
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        console.log(
          `Received message on ${topic}: ${message.value.toString()}`,
        );

        const notice = JSON.parse(message.value.toString());

        const mappedData = {
          types: ["inApp"],
          isStored: true,
          template: "weeklySummaryAvailableTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/summaries/&#39;+id",
            actionText: "&#39;Review your weekly summary&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument(
          "ks_weeklySummaryView",
          dataViewId,
        );

        this.dataSource = dataSource.source;
        mappedData.metadata = {
          ...mappedData.metadata,
          dataSource: dataSource.source,
        };

        const targetuser = mappedData.metadata.dataSource["userId"];
        mappedData.to = targetuser;
        await notificationService.sendNotification(mappedData);
      } catch (error) {
        console.error("weeklySummaryService.weeklySummary.created ", error);
      }
    },
  });
};

module.exports = weeklySummaryAvailableListener;
