class Api::V1::Accounts::Conversations::MessagesController < Api::V1::Accounts::Conversations::BaseController
  # before_action :ensure_api_inbox, only: :update

  def index
    @messages = message_finder.perform
  end

  def create
    user = Current.user || @resource
    mb = Messages::MessageBuilder.new(user, @conversation, params)
    @message = mb.perform
  rescue StandardError => e
    render_could_not_create_error(e.message)
  end

  def update
    # Track who performed the update so listeners can use it
    with_execution_context do
      # If status update is requested, ensure it's allowed only for API inboxes
      return if permitted_status_params[:status].present? && !ensure_api_inbox!

      handle_status_update
      handle_content_update
      @message = message
    end
  rescue StandardError => e
    render_could_not_create_error(e.message)
  end

  def destroy
    ActiveRecord::Base.transaction do
      # keeps the forward marker so replies to a deleted forward stay out of this conversation
      message.update!(content: I18n.t('conversations.messages.deleted'), content_type: :text,
                      content_attributes: message.content_attributes.slice('forwarded_message_id').merge(deleted: true))
      message.attachments.destroy_all
    end
  end

  def retry
    return if message.blank?

    ::SendReplyJob.perform_later(message.id) if claim_message_retry
  rescue StandardError => e
    render_could_not_create_error(e.message)
  end

  def translate
    return head :ok if already_translated_content_available?

    translated_content = translate_message

    if translated_content.present?
      translations = {}
      translations[permitted_params[:target_language]] = translated_content
      translations = message.translations.merge!(translations) if message.translations.present?
      message.update!(translations: translations, translation_provider: translation_provider)
    end

    render json: { content: translated_content }
  rescue Integrations::GoogleTranslate::Client::InvalidCredentials => e
    render_could_not_create_error(e.message)
  rescue Google::Cloud::Error => e
    # `details` carries the clean human message; `message` includes gRPC debug noise
    render_could_not_create_error(e.details.presence || e.message)
  end

  private

  def translation_provider
    'google_translate'
  end

  def translate_message
    hook = Current.account.hooks.find_by(app_id: 'google_translate')
    Integrations::GoogleTranslate::ProcessorService.new(hook: hook).translate_message(message, permitted_params[:target_language]) if hook
  end

  def message
    @message ||= @conversation.messages.find(permitted_params[:id])
  end

  def message_finder
    @message_finder ||= MessageFinder.new(@conversation, params)
  end

  def claim_message_retry
    message.with_lock do
      next false unless message.failed?

      Messages::StatusUpdateService.new(message, 'sent').perform
      clear_source_id unless @conversation.inbox.api? || @conversation.inbox.web_widget?
      true
    end
  end

  def clear_source_id
    Rails.logger.info "Cleared older source ID #{message.source_id} for message #{message.id}" if message.source_id.present?
    message.update!(source_id: nil)
  end

  def permitted_params
    params.permit(:id, :target_language)
  end

  def permitted_status_params
    params.permit(:status, :external_error)
  end

  def permitted_content_params
    # Allow updating content and content_attributes
    params.permit(:content, :remove_attachments, content_attributes: {})
  end

  def already_translated_content_available?
    message.translations.present? && message.translations[permitted_params[:target_language]].present?
  end

  # API inbox check
  def ensure_api_inbox!
    # Only API inboxes can update message status
    if @conversation.inbox.api?
      true
    else
      render json: { error: 'Message status update is only allowed for API inboxes' }, status: :forbidden
      false
    end
  end

  # Extracted helpers to reduce complexity of update
  def with_execution_context
    Current.executed_by = Current.user || @resource
    yield
  ensure
    # Reset executed_by to avoid leaking context
    Current.executed_by = nil
  end

  def handle_status_update
    status = permitted_status_params[:status]
    return if status.blank?

    Messages::StatusUpdateService.new(
      message,
      status,
      permitted_status_params[:external_error]
    ).perform
  end

  def handle_content_update
    attrs = permitted_content_params
    return if attrs.blank?

    # remove_attachments parameter is extracted from the attributes hash before persisting to avoid storing it as a message attribute
    remove_attachments = attrs.delete(:remove_attachments)

    if attrs.key?(:content_attributes)
      merged_attrs = (message.content_attributes || {}).deep_merge(attrs[:content_attributes].to_h)
      attrs = attrs.merge(content_attributes: merged_attrs)
    end

    message.update!(attrs)
    remove_message_attachments if remove_attachments.to_s == 'true'
  end

  def remove_message_attachments
    attachments_count = message.attachments.count
    message.attachments.each { |attachment| attachment.file.purge if attachment.file.attached? }
    message.attachments.destroy_all
    Rails.logger.info "Removed #{attachments_count} attachments from message #{message.id} " \
                      "in conversation #{message.conversation_id} for account #{message.account_id}"
  end
end

Api::V1::Accounts::Conversations::MessagesController.prepend_mod_with('Api::V1::Accounts::Conversations::MessagesController')
