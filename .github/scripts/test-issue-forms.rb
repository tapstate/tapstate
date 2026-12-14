require 'minitest/autorun'
require 'psych'

class IssueFormsTest < Minitest::Test
  ROOT = File.expand_path('../ISSUE_TEMPLATE', __dir__)
  FORMS = %w[01-op-bug.yml 02-cloud-bug.yml].freeze

  def test_bug_reports_allow_unknown_reproduction_and_keep_triage
    FORMS.each do |name|
      form = Psych.safe_load(File.read(File.join(ROOT, name)))
      fields = form.fetch('body').select { |item| item['id'] }.to_h { |item| [item['id'], item] }
      assert_includes form.fetch('labels'), 'needs-triage', name
      assert_equal true, fields.fetch('what').fetch('validations').fetch('required'), name
      refute fields.fetch('repro').fetch('validations', {}).fetch('required', false), name
      assert_match(/unknown/i, fields.fetch('repro').fetch('attributes').fetch('description'), name)
      assert_match(/credentials/i, form.fetch('body').first.fetch('attributes').fetch('value'), name)
    end
  end
end
