const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-rateLimitWarning-group`,
});

const rateLimitWarningListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "adminService.userRateLimit.warning",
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
          template: "rateLimitWarningTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/profile/usage&#39;",
            actionText: "&#39;View Usage Details&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument(
          "ks_rateLimitWarningContextView",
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
        console.error("adminService.userRateLimit.warning ", error);
      }
    },
  });
};

module.exports = rateLimitWarningListener;
