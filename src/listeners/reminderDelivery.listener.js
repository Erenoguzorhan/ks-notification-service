const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-reminderDelivery-group`,
});

const reminderDeliveryListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "remindersService.reminder.triggered",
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
          types: ["push"],
          isStored: true,
          template: "reminderDeliveryTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/reminders&#39;",
            actionText: "&#39;View your reminders&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument("ks_reminderListView", dataViewId);

        this.dataSource = dataSource.source;
        mappedData.metadata = {
          ...mappedData.metadata,
          dataSource: dataSource.source,
        };

        const targetuser = mappedData.metadata.dataSource["userId"];
        mappedData.to = targetuser;
        await notificationService.sendNotification(mappedData);
      } catch (error) {
        console.error("remindersService.reminder.triggered ", error);
      }
    },
  });
};

module.exports = reminderDeliveryListener;
