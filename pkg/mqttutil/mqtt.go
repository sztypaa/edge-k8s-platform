package mqttutil

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// ConfigureBrokerAddress sets broker address and embedded URL credentials on opts.
func ConfigureBrokerAddress(opts *mqtt.ClientOptions, broker string) {
	ConfigureBroker(opts, broker, "", "")
}

// ConfigureBroker sets broker address and optional credentials on opts.
// Credentials embedded in the broker URL take precedence over user/pass arguments.
func ConfigureBroker(opts *mqtt.ClientOptions, broker, user, pass string) {
	brokerURL, err := url.Parse(broker)
	if err == nil && brokerURL.User != nil {
		opts.AddBroker(fmt.Sprintf("%s://%s", brokerURL.Scheme, brokerURL.Host))
		opts.SetUsername(brokerURL.User.Username())
		password, _ := brokerURL.User.Password()
		opts.SetPassword(password)
		return
	}
	opts.AddBroker(broker)
	if user != "" {
		opts.SetUsername(user)
	}
	if pass != "" {
		opts.SetPassword(pass)
	}
}

// ConnectWithRetry repeatedly attempts to connect client to the MQTT broker until
// the connection succeeds or ctx is cancelled.
func ConnectWithRetry(ctx context.Context, client mqtt.Client, retryInterval time.Duration) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		token := client.Connect()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-token.Done():
		}
		if token.Error() != nil {
			log.Printf("[WARN] Initial MQTT connect failed: %v, retrying in %v...", token.Error(), retryInterval)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryInterval):
			}
			continue
		}
		return nil
	}
}

// SubscribeTopic subscribes client to topic with the given QoS and handler.
func SubscribeTopic(client mqtt.Client, topic string, qos byte, handler mqtt.MessageHandler) error {
	token := client.Subscribe(topic, qos, handler)
	token.Wait()
	return token.Error()
}

// PublishJSON marshals payload as JSON and publishes it with retained=false.
func PublishJSON(client mqtt.Client, topic string, qos byte, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload for %s: %w", topic, err)
	}
	token := client.Publish(topic, qos, false, data)
	token.Wait()
	if token.Error() != nil {
		return fmt.Errorf("publish to %s: %w", topic, token.Error())
	}
	return nil
}
