package devlab.sudip.kafkajava.consumers.notification;

import javax.mail.*;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.util.Properties;

public class EmailUtil {

    private static final String FROM = System.getenv("MAIL_FROM");
    private static final String APP_PASSWORD = System.getenv("MAIL_APP_PASSWORD");

    static {
        if (FROM == null || APP_PASSWORD == null) {
            throw new RuntimeException("❌ Email environment variables not set");
        }
    }

    public static void sendEmail(String to, String subject, String body) {

        Properties props = new Properties();
        System.out.println(System.getenv("MAIL_FROM")); // should print email
        props.put("mail.smtp.host", "smtp.gmail.com");
        props.put("mail.smtp.port", "587");
        props.put("mail.smtp.auth", "true");
        props.put("mail.smtp.starttls.enable", "true");

        Session session = Session.getInstance(props,
                new Authenticator() {
                    @Override
                    protected PasswordAuthentication getPasswordAuthentication() {
                        return new PasswordAuthentication(FROM, APP_PASSWORD);
                    }
                });

        try {
            Message message = new MimeMessage(session);
            message.setFrom(new InternetAddress(FROM));
            message.setRecipients(
                    Message.RecipientType.TO,
                    InternetAddress.parse(to)
            );
            message.setSubject(subject);
            message.setText(body);

            Transport.send(message);
            System.out.println("📧 Email sent to " + to);

        } catch (MessagingException e) {
            throw new RuntimeException("Email send failed", e);
        }
    }
}
